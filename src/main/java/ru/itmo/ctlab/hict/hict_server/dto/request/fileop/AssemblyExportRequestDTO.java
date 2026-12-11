package ru.itmo.ctlab.hict.hict_server.dto.request.fileop;

import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyExportSettings;

public record AssemblyExportRequestDTO(long spacerLength, boolean preserveImportedGaps,
                                       boolean useRenamedContigs, String source) {
  public static AssemblyExportRequestDTO fromJson(JsonObject input, boolean preserveGapsByDefault, String source) {
    return new AssemblyExportRequestDTO(
      input.getLong("defaultSpacerLength", AssemblyExportSettings.gapLengthBp()),
      input.getBoolean("preserveImportedGaps", preserveGapsByDefault),
      input.getBoolean("useRenamedContigs", false),
      input.getString("source", source)
    );
  }
}
