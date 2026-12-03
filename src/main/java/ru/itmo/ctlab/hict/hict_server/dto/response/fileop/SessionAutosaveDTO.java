package ru.itmo.ctlab.hict.hict_server.dto.response.fileop;

import java.util.List;

public final class SessionAutosaveDTO {
  private SessionAutosaveDTO() {}

  public record Status(boolean enabled, int intervalSeconds, String lastAutosaveAt,
                       int editsSinceSave, String lastSavedAt, String warning, long warningId) {}

  public record Entry(String file, String map, String savedAt, String lastSavedAt, int edits,
                      boolean fasta, int tracks, int layers, long sizeBytes) {}

  public record Entries(List<Entry> files, String directory, long totalBytes, int retentionDays) {}
}
