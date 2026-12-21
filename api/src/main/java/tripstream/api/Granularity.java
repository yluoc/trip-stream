package tripstream.api;

import java.time.Duration;

/** Series resolutions, with the longest range each accepts. */
public enum Granularity {
  FIVE_MINUTES("5m", Duration.ofDays(7)),
  HOUR("1h", Duration.ofDays(31));

  private final String label;
  private final Duration maxRange;

  Granularity(String label, Duration maxRange) {
    this.label = label;
    this.maxRange = maxRange;
  }

  public String label() {
    return label;
  }

  public Duration maxRange() {
    return maxRange;
  }

  public static Granularity of(String label) {
    for (Granularity g : values()) {
      if (g.label.equals(label)) {
        return g;
      }
    }
    throw ApiException.badRequest(
        "invalid-granularity", "granularity must be 5m or 1h, not '" + label + "'.");
  }
}
