package tripstream.flink;

import java.time.Instant;
import java.util.Arrays;
import tripstream.events.TripCompleted;
import tripstream.events.TripEvent;
import tripstream.events.TripRequested;
import tripstream.events.TripStarted;

/**
 * The zone metrics, defined once. An event counts toward the window containing its event_time, in
 * the zone on the event's envelope:
 *
 * <ul>
 *   <li>requests: TripRequested (pickup zone);
 *   <li>pickups: TripStarted (pickup zone), with wait = event_time − request_time;
 *   <li>completions: TripCompleted (dropoff zone). This is also the supply proxy: a dropoff is a
 *       driver who just became free in the zone. It is not observed driver supply;
 *   <li>demand_supply_proxy_ratio = requests / completions, null when there are no completions;
 *   <li>mean_fare_cents = round-half-up(sum of base fares / completions), null when none;
 *   <li>tips_sum_cents: sum of tips over completions. Null for a window whose accumulator was
 *       restored from a savepoint taken before the metric existed: it saw only part of the window.
 * </ul>
 *
 * Wait percentiles are exact (nearest-rank over every pickup in the window): a zone-window held at
 * most 128 pickups in 2025-01 (median 6), so a sketch would only add error.
 */
public final class ZoneMetrics {
  private ZoneMetrics() {}

  /**
   * Window accumulator. A Flink POJO (public fields, no-arg constructor) so its state schema can
   * evolve across savepoints.
   */
  public static final class Acc {
    public long elements;
    public long requests;
    public long completions;
    public long fareSumCents;
    public int pickups;
    public int[] waitsS = new int[0];

    /**
     * Left null by the constructor on purpose. Restoring state written before this field existed
     * creates the object with the no-arg constructor and fills only the old fields, so null marks
     * an accumulator that missed part of its window; {@link #newAcc} starts at 0.
     */
    public Long tipsSumCents;

    public Acc() {}
  }

  public static Acc newAcc() {
    Acc a = new Acc();
    a.tipsSumCents = 0L;
    return a;
  }

  public record Row(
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

  /** Whether the event can change any metric. DriverArrived cannot. */
  public static boolean contributes(TripEvent e) {
    Object p = e.getPayload();
    return p instanceof TripRequested || p instanceof TripStarted || p instanceof TripCompleted;
  }

  public static Acc add(Acc acc, TripEvent e) {
    acc.elements++;
    Object p = e.getPayload();
    if (p instanceof TripRequested) {
      acc.requests++;
    } else if (p instanceof TripStarted s) {
      long waitMs = e.getEventTime().toEpochMilli() - s.getRequestTime().toEpochMilli();
      if (acc.pickups == acc.waitsS.length) {
        acc.waitsS = Arrays.copyOf(acc.waitsS, Math.max(8, acc.waitsS.length * 2));
      }
      acc.waitsS[acc.pickups++] = (int) (waitMs / 1000);
    } else if (p instanceof TripCompleted c) {
      acc.completions++;
      acc.fareSumCents += c.getBaseFareCents();
      if (acc.tipsSumCents != null) {
        acc.tipsSumCents += c.getTipsCents();
      }
    }
    return acc;
  }

  public static Acc merge(Acc a, Acc b) {
    Acc m = new Acc();
    m.elements = a.elements + b.elements;
    m.requests = a.requests + b.requests;
    m.completions = a.completions + b.completions;
    m.fareSumCents = a.fareSumCents + b.fareSumCents;
    m.pickups = a.pickups + b.pickups;
    m.tipsSumCents =
        a.tipsSumCents == null || b.tipsSumCents == null ? null : a.tipsSumCents + b.tipsSumCents;
    m.waitsS = Arrays.copyOf(a.waitsS, m.pickups);
    System.arraycopy(b.waitsS, 0, m.waitsS, a.pickups, b.pickups);
    return m;
  }

  public static Row result(int zoneId, Instant windowStart, Instant windowEnd, Acc acc) {
    int[] waits = Arrays.copyOf(acc.waitsS, acc.pickups);
    Arrays.sort(waits);
    return new Row(
        zoneId,
        windowStart,
        windowEnd,
        acc.requests,
        acc.pickups,
        nearestRank(waits, 50),
        nearestRank(waits, 90),
        acc.completions,
        acc.completions == 0 ? null : (double) acc.requests / acc.completions,
        acc.fareSumCents,
        acc.completions == 0 ? null : divideHalfUp(acc.fareSumCents, acc.completions),
        acc.tipsSumCents);
  }

  /** Nearest-rank percentile: the smallest value with at least p% of values at or below it. */
  static Integer nearestRank(int[] sorted, int p) {
    if (sorted.length == 0) {
      return null;
    }
    int rank = (int) Math.ceil(p / 100.0 * sorted.length);
    return sorted[Math.max(rank, 1) - 1];
  }

  /** Rounds half away from zero; fares are non-negative here, so half up. */
  static long divideHalfUp(long num, long den) {
    return Math.floorDiv(2 * num + den, 2 * den);
  }
}
