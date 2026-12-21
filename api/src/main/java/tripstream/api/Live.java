package tripstream.api;

/**
 * A zone's newest window. {@code fresh} is true only from Redis, whose keys expire 15 minutes after
 * the stream last wrote them; a Cassandra fallback is never fresh and says why it was used.
 */
public record Live(
    int zoneId, Source source, boolean fresh, FallbackReason fallbackReason, Point point) {
  public enum Source {
    REDIS,
    CASSANDRA
  }

  public enum FallbackReason {
    /** Redis failed or timed out. */
    REDIS_UNAVAILABLE,
    /** Redis has no key for the zone: nothing written for it in the last 15 minutes. */
    NOT_IN_REDIS
  }
}
