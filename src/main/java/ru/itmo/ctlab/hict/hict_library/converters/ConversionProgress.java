package ru.itmo.ctlab.hict.hict_library.converters;

/** Metadata shared by converter progress messages and external log consumers. */
public final class ConversionProgress {
  private ConversionProgress() {
  }

  public static String timestamp() {
    return " t=" + System.currentTimeMillis();
  }

  public static String startPhase(String label, long total) {
    // An empty phase is already complete.
    return label + ": " + (total == 0 ? 100 : 0) + "% (0/" + total + "), elapsed=00:00, eta="
      + (total == 0 ? "00:00" : "warming-up") + timestamp();
  }
}
