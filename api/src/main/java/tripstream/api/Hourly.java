package tripstream.api;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Hours from 5-minute windows, with the stream's definitions (ZoneMetrics): counts and sums add,
 * the ratio and mean fare are recomputed from the sums, and tips are null if any window's are. Wait
 * percentiles are null: percentiles of windows don't give the hour's, and the exact hourly ones are
 * in Iceberg's hourly rollup.
 */
public final class Hourly {
  private Hourly() {}

  /** One point per hour that has at least one window, in time order. */
  public static List<Point> of(List<Point> windows) {
    Map<Instant, List<Point>> byHour = new TreeMap<>();
    for (Point p : windows) {
      byHour
          .computeIfAbsent(p.windowStart().truncatedTo(ChronoUnit.HOURS), h -> new ArrayList<>())
          .add(p);
    }
    List<Point> out = new ArrayList<>(byHour.size());
    byHour.forEach((hour, ps) -> out.add(sum(hour, ps)));
    return out;
  }

  private static Point sum(Instant hour, List<Point> ps) {
    long requests = 0;
    long pickups = 0;
    long completions = 0;
    long fare = 0;
    Long tips = 0L;
    for (Point p : ps) {
      requests += p.requests();
      pickups += p.pickups();
      completions += p.completions();
      fare += p.fareSumCents();
      tips = tips == null || p.tipsSumCents() == null ? null : tips + p.tipsSumCents();
    }
    return new Point(
        ps.get(0).zoneId(),
        hour,
        hour.plus(1, ChronoUnit.HOURS),
        requests,
        pickups,
        null,
        null,
        completions,
        completions == 0 ? null : (double) requests / completions,
        fare,
        completions == 0 ? null : Math.floorDiv(2 * fare + completions, 2 * completions),
        tips);
  }
}
