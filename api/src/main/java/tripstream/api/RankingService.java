package tripstream.api;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Service;

/** Zones ranked by a metric in one 5-minute window. Placeholder zones (264, 265) are not ranked. */
@Service
public class RankingService {
  public static final int MAX_LIMIT = 50;

  private final CassandraStore cassandra;
  private final ZoneDirectory zones;

  public RankingService(CassandraStore cassandra, ZoneDirectory zones) {
    this.cassandra = cassandra;
    this.zones = zones;
  }

  public record Ranked(int rank, int zoneId, double value, Point point) {}

  public List<Ranked> top(Instant windowStart, Metric metric, int limit) {
    if (windowStart.getEpochSecond() % 300 != 0 || windowStart.getNano() != 0) {
      throw ApiException.badRequest(
          "invalid-window",
          "windowStart must be on a 5-minute boundary, e.g. 2025-01-15T08:05:00Z.");
    }
    if (limit < 1 || limit > MAX_LIMIT) {
      throw ApiException.badRequest(
          "invalid-limit", "limit must be between 1 and " + MAX_LIMIT + ".");
    }
    List<Point> rows = cassandra.window(windowStart);
    Map<Integer, Zone> known = zones.byIds(rows.stream().map(Point::zoneId).toList());
    List<Point> ranked =
        rows.stream()
            .filter(p -> known.containsKey(p.zoneId()) && !known.get(p.zoneId()).placeholder())
            .filter(p -> metric.of(p) != null)
            .sorted(
                Comparator.comparing((Point p) -> metric.of(p))
                    .reversed()
                    .thenComparing(Point::zoneId))
            .limit(limit)
            .toList();
    List<Ranked> out = new ArrayList<>(ranked.size());
    for (int i = 0; i < ranked.size(); i++) {
      Point p = ranked.get(i);
      out.add(new Ranked(i + 1, p.zoneId(), metric.of(p), p));
    }
    return out;
  }
}
