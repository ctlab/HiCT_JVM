package ru.itmo.ctlab.hict.hict_server.dto.request.fileop;

import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.MissingComponentsPolicy;
import ru.itmo.ctlab.hict.hict_server.dto.RequestJson;

import java.util.Locale;

public record LoadAgpRequestDTO(String filename, String source, MissingComponentsPolicy missingComponentsPolicy,
                                boolean skipProblemLines, String checkedSha256) {
  public static LoadAgpRequestDTO fromJson(JsonObject input) {
    final String filename = RequestJson.requireString(input,
      input.getValue("agpFilename") == null ? "assemblyFilename" : "agpFilename");
    final String source = RequestJson.optionalString(input, "source", "PRIMARY").strip().toUpperCase(Locale.ROOT);
    final var policy = MissingComponentsPolicy.valueOf(RequestJson.optionalString(input, "missingComponentsPolicy", "REQUIRE_CHOICE"));
    return new LoadAgpRequestDTO(filename, source, policy, input.getBoolean("skipProblemLines", false),
      RequestJson.optionalString(input, "checkedSha256", null));
  }
}
