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
 * Batch reference for the streaming job, written from the definitions rather than from the job's
 * code: dedupe by event_id (first copy wins), find the too-late events by replaying each
 * partition's watermark, bucket the rest into the 5-minute window of their event_time in their
 * zone, and apply the metric definitions. No Flink.
 */
final class ReferenceZoneMetrics {
  private ReferenceZoneMetrics() {}

  record Key(int zone, Instant windowStart) {}

  /**
   * Event ids the job must send to events_late: first copies of metric events whose window ended
   * more than the allowed lateness before their partition's watermark (max event_time so far,
   * duplicates included, minus the bound, minus 1 ms), read in offset order.
   */
  static Set<String> tooLate(List<TopicEvents.Polled> topic) {
    long bound = Watermarks.OUT_OF_ORDERNESS.toMillis();
    long lateness = ZoneWindows.ALLOWED_LATENESS.toMillis();
    long size = ZoneWindows.SIZE.toMillis();
    Map<Integer, Long> max = new java.util.HashMap<>();
    Set<String> seen = new HashSet<>();
    Set<String> late = new java.util.LinkedHashSet<>();
    for (TopicEvents.Polled p : topic) {
      TripEvent e = p.event();
      long ts = e.getEventTime().toEpochMilli();
      Long m = max.get(p.partition());
      if (seen.add(e.getEventId()) && m != null && ZoneMetrics.contributes(e)) {
        long end = ts - Math.floorMod(ts, size) + size;
        if (end - 1 + lateness <= m - bound - 1) {
          late.add(e.getEventId());
        }
      }
      max.merge(p.partition(), ts, Math::max);
    }
    return late;
  }

  /** The rows every store must hold: metrics over the distinct events that were not too late. */
  static List<ZoneMetrics.Row> expected(List<TopicEvents.Polled> topic) {
    Set<String> late = tooLate(topic);
    return compute(
        topic.stream()
            .map(TopicEvents.Polled::event)
            .filter(e -> !late.contains(e.getEventId()))
            .toList());
  }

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
