package ru.itmo.ctlab.hict.hict_server.dto.response.conversion;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.jetbrains.annotations.NotNull;

import java.util.List;

public record ConversionJobDTO(
  @NotNull String jobId,
  @NotNull String status,
  @NotNull String sourceFilename,
  @NotNull String outputFilename,
  @NotNull String direction,
  @NotNull String currentStage,
  @NotNull String currentStageLabel,
  @NotNull String stageDetail,
  double stageProgress,
  double overallProgress,
  double resolutionProgress,
  long currentResolution,
  long elapsedMillis,
  long etaMillis,
  long resolutionElapsedMillis,
  long resolutionEtaMillis,
  long inputSizeBytes,
  long outputSizeBytes,
  @NotNull String toolchainSource,
  @NotNull String toolchainSummary,
  @NotNull List<@NotNull String> toolchainNotices,
  @NotNull List<@NotNull String> toolchainCitations,
  @NotNull List<@NotNull String> logs,
  @NotNull String error,
  @JsonInclude(JsonInclude.Include.NON_NULL) Integer stageIndex,
  @JsonInclude(JsonInclude.Include.NON_NULL) Integer stageCount,
  @JsonInclude(JsonInclude.Include.NON_EMPTY) String exportMethod,
  @JsonInclude(JsonInclude.Include.NON_EMPTY) String exportValidation,
  @JsonInclude(JsonInclude.Include.NON_EMPTY) List<ExportResolution> exportResolutions,
  @JsonInclude(JsonInclude.Include.NON_NULL) Long temporaryBytes,
  @JsonInclude(JsonInclude.Include.NON_NULL) Resources resources
) {
  public record ExportResolution(long resolution, String phase, long done, long total) {
  }

  public record Resources(int threads, int requestedThreads,
                          @JsonInclude(JsonInclude.Include.NON_NULL) String threadLimitReason,
                          @JsonInclude(JsonInclude.Include.NON_NULL) Long memoryBudgetBytes,
                          @JsonInclude(JsonInclude.Include.NON_NULL) Long reservedMemoryBytes,
                          @JsonInclude(JsonInclude.Include.NON_NULL) Long peakReservedMemoryBytes) {
  }
}
