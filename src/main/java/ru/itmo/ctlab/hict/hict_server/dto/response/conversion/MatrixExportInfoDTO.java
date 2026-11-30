package ru.itmo.ctlab.hict.hict_server.dto.response.conversion;

import java.util.List;

public record MatrixExportInfoDTO(List<Level> resolutions, long sourceBytes, long freeBytes, int threads,
                                  long memoryLimitBytes, boolean hictkAvailable,
                                  double directPixelsPerSecond, double rebuildPixelsPerSecond,
                                  int originalContigCount, long originalLengthBp) {
  public record Level(long resolution, long estimatedPixels, boolean floatingPoint) {
  }
}
