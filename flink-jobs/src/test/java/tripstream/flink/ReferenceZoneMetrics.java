package tripstream.flink;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import tripstream.events.TripEvent;

/**
 * Batch reference for the streaming job: dedupe by event_id (first copy wins), bucket each event
 * into the 5-minute window of its event_time in its zone, and apply the metric definitions. No
 * Flink, no watermarks, no lateness. The integration test removes events the job routed to
 * events_late before calling this.
 */
final class ReferenceZoneMetrics {
  private ReferenceZoneMetrics() {}

  record Key(int zone, Instant windowStart) {}

  static List<ZoneMetrics.Row> compute(Collection<TripEvent> events) {
    long size = Duration.ofMinutes(5).toMillis();
    Set<String> seen = new HashSet<>();
    Map<Key, ZoneMetrics.Acc> accs =
        new TreeMap<>(Comparator.comparing(Key::windowStart).thenComparingInt(Key::zone));
    for (TripEvent e : events) {
      if (!seen.add(e.getEventId()) || !ZoneMetrics.contributes(e)) {
        continue;
      }
      long t = e.getEventTime().toEpochMilli();
      Key k = new Key(e.getZoneId(), Instant.ofEpochMilli(t - Math.floorMod(t, size)));
      ZoneMetrics.add(accs.computeIfAbsent(k, x -> new ZoneMetrics.Acc()), e);
    }
    List<ZoneMetrics.Row> rows = new ArrayList<>();
    accs.forEach(
        (k, acc) ->
            rows.add(
                ZoneMetrics.result(
                    k.zone(), k.windowStart(), k.windowStart().plusMillis(size), acc)));
    return rows;
  }
}
