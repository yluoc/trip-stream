package tripstream.api;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

/**
 * A zone's metrics over a range. 1h is aggregated here from the 5-minute rows: an hour is 12 rows
 * of one partition, and the longest 1h range (31 days) is ~8,900 rows from 31 partitions, read in
 * parallel. A second, hourly Cassandra table would double the stream's and the publish's writes and
 * add a table that can disagree with the first.
 */
@Service
public class SeriesService {
  private final CassandraStore cassandra;
  private final ZoneDirectory zones;

  public SeriesService(CassandraStore cassandra, ZoneDirectory zones) {
    this.cassandra = cassandra;
    this.zones = zones;
  }

  public List<Point> series(int zone, Instant from, Instant to, Granularity g) {
    zones.get(zone).orElseThrow(() -> unknownZone(zone));
    if (!from.isBefore(to)) {
      throw ApiException.badRequest("invalid-range", "from must be before to.");
    }
    if (Duration.between(from, to).compareTo(g.maxRange()) > 0) {
      throw new ApiException(
          HttpStatus.BAD_REQUEST,
          "range-too-large",
          "The range is longer than "
              + g.maxRange().toDays()
              + " days, the most granularity "
              + g.label()
              + " allows.",
          Map.of("maxRange", g.maxRange().toString(), "granularity", g.label()));
    }
    List<Point> windows = cassandra.range(zone, from, to);
    return g == Granularity.HOUR ? Hourly.of(windows) : windows;
  }

  static ApiException unknownZone(int zone) {
    return ApiException.notFound("unknown-zone", "There is no zone " + zone + ".");
  }
}
