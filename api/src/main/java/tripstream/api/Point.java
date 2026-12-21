package tripstream.api;

import java.time.Instant;

/**
 * One zone's metrics over [windowStart, windowEnd): a 5-minute window as the stores hold it, or an
 * hour aggregated from those (see {@link Hourly}). Money is in cents.
 */
public record Point(
    int zoneId,
    Instant windowStart,
    Instant windowEnd,
    long requests,
    long pickups,
    Integer waitP50S,
    Integer waitP90S,
    long completions,
    Double demandSupplyProxyRatio,
    long fareSumCents,
    Long meanFareCents,
    Long tipsSumCents) {}
