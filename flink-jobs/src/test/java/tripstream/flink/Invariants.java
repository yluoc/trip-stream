package tripstream.flink;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.Row;
import io.lettuce.core.api.sync.RedisCommands;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import tripstream.tables.Tables;

/**
 * The end-to-end invariant, checked after every integration and failure scenario. Given what is in
 * the topic, every store must hold exactly what the definitions say:
 *
 * <ul>
 *   <li>events_raw holds each distinct event once; events_late holds exactly the events that were
 *       too late on their partition (ReferenceZoneMetrics.tooLate);
 *   <li>zone_metrics_5m, with equality deletes applied, has one row per (zone_id, window_start) and
 *       equals the reference over the distinct events that were not too late;
 *   <li>both Cassandra tables hold the same rows as Iceberg;
 *   <li>Redis holds each zone's newest Iceberg window.
 * </ul>
 */
final class Invariants {
  record Stores(Catalog catalog, CqlSession cassandra, RedisCommands<String, String> redis) {}

  record Key(int zone, Instant windowStart) implements Comparable<Key> {
    @Override
    public int compareTo(Key o) {
      int c = windowStart.compareTo(o.windowStart);
      return c != 0 ? c : Integer.compare(zone, o.zone);
    }
  }

  private static final int EXAMPLES = 5;

  private Invariants() {}

  /** Violations, empty when the invariant holds. */
  static List<String> check(List<TopicEvents.Polled> topic, Stores s) throws Exception {
    return check(topic, s, Map.of());
  }

  /**
   * As {@link #check(List, Stores)}, but a column in {@code addedAt} may be null in windows that
   * start at or before its instant: they existed before the job that computes the column took over,
   * and their accumulators missed part of the window. Everywhere else it must match exactly.
   */
  static List<String> check(List<TopicEvents.Polled> topic, Stores s, Map<String, Instant> addedAt)
      throws Exception {
    List<String> v = new ArrayList<>();
    Set<String> late = ReferenceZoneMetrics.tooLate(topic);
    Set<String> distinct =
        topic.stream().map(p -> p.event().getEventId()).collect(Collectors.toSet());

    checkIds("events_raw", eventIds(s.catalog(), Tables.EVENTS_RAW), distinct, v);
    checkIds("events_late", eventIds(s.catalog(), Tables.EVENTS_LATE), late, v);

    List<Record> icebergRows = read(s.catalog(), Tables.ZONE_METRICS_5M);
    Map<Key, Map<String, Object>> iceberg = new TreeMap<>();
    for (Record r : icebergRows) {
      Map<String, Object> m = fromIceberg(r);
      if (iceberg.put(key(m), m) != null) {
        v.add("zone_metrics_5m: duplicate row for " + key(m));
      }
    }
    Map<Key, Map<String, Object>> expected = new TreeMap<>();
    for (ZoneMetrics.Row r : ReferenceZoneMetrics.expected(topic)) {
      Map<String, Object> m = fromReference(r);
      Map<String, Object> got = iceberg.get(key(m));
      addedAt.forEach(
          (col, at) -> {
            if (got != null && got.get(col) == null && !r.windowStart().isAfter(at)) {
              m.put(col, null);
            }
          });
      expected.put(key(m), m);
    }
    compare("zone_metrics_5m vs reference", iceberg, expected, v);

    if (s.cassandra() != null) {
      compare(
          "cassandra zone_metrics_by_zone vs iceberg",
          cassandra(s, "zone_metrics_by_zone", v),
          iceberg,
          v);
      compare(
          "cassandra zone_metrics_by_window vs iceberg",
          cassandra(s, "zone_metrics_by_window", v),
          iceberg,
          v);
    }
    if (s.redis() != null) {
      checkRedis(s.redis(), iceberg, v);
    }
    return v;
  }

  private static void checkIds(
      String table, List<String> ids, Set<String> expected, List<String> v) {
    Set<String> actual = new HashSet<>(ids);
    if (actual.size() != ids.size()) {
      v.add(table + ": " + (ids.size() - actual.size()) + " duplicate event_ids");
    }
    diff(table + " missing", expected, actual, v);
    diff(table + " unexpected", actual, expected, v);
  }

  private static void diff(String what, Set<String> a, Set<String> b, List<String> v) {
    List<String> only = a.stream().filter(x -> !b.contains(x)).sorted().toList();
    if (!only.isEmpty()) {
      v.add(
          what + ": " + only.size() + " e.g. " + only.subList(0, Math.min(EXAMPLES, only.size())));
    }
  }

  private static void compare(
      String what,
      Map<Key, Map<String, Object>> actual,
      Map<Key, Map<String, Object>> expected,
      List<String> v) {
    List<String> missing = new ArrayList<>();
    List<String> extra = new ArrayList<>();
    List<String> differ = new ArrayList<>();
    expected.forEach(
        (k, e) -> {
          Map<String, Object> a = actual.get(k);
          if (a == null) {
            missing.add(k.toString());
          } else if (!a.equals(e)) {
            differ.add(k + " expected " + e + " got " + a);
          }
        });
    actual.keySet().stream()
        .filter(k -> !expected.containsKey(k))
        .forEach(k -> extra.add(k.toString()));
    report(what + " missing", missing, v);
    report(what + " unexpected", extra, v);
    report(what + " different", differ, v);
  }

  private static void report(String what, List<String> items, List<String> v) {
    if (!items.isEmpty()) {
      v.add(
          what
              + ": "
              + items.size()
              + " e.g. "
              + items.subList(0, Math.min(EXAMPLES, items.size())));
    }
  }

  private static void checkRedis(
      RedisCommands<String, String> redis, Map<Key, Map<String, Object>> iceberg, List<String> v) {
    Map<Integer, Map<String, Object>> newest = new HashMap<>();
    iceberg.forEach((k, m) -> newest.merge(k.zone(), m, (a, b) -> b));
    List<String> wrong = new ArrayList<>();
    newest.forEach(
        (zone, want) -> {
          Map<String, String> h = redis.hgetall(RedisLatest.key(zone));
          Map<String, Object> got = h.isEmpty() ? null : fromRedis(h);
          if (!want.equals(got)) {
            wrong.add("zone " + zone + " expected " + want + " got " + got);
          }
        });
    report("redis newest window per zone", wrong, v);
    List<String> keys = redis.keys("zone:*:latest");
    if (keys.size() != newest.size()) {
      v.add("redis: " + keys.size() + " zone keys for " + newest.size() + " zones");
    }
  }

  private static Map<Key, Map<String, Object>> cassandra(Stores s, String table, List<String> v) {
    Map<Key, Map<String, Object>> rows = new TreeMap<>();
    for (Row r :
        s.cassandra().execute("SELECT * FROM " + CassandraUpserts.KEYSPACE + "." + table)) {
      Map<String, Object> m = new LinkedHashMap<>();
      for (String c : Rows.metricColumns()) {
        m.put(c, r.getObject(c));
      }
      if (r.getColumnDefinitions().contains("day")
          && !Objects.equals(
              r.getLocalDate("day"),
              ((Instant) m.get("window_start")).atOffset(ZoneOffset.UTC).toLocalDate())) {
        v.add(table + ": day " + r.getLocalDate("day") + " for window " + m.get("window_start"));
      }
      rows.put(key(m), m);
    }
    return rows;
  }

  private static Key key(Map<String, Object> m) {
    return new Key((Integer) m.get("zone_id"), (Instant) m.get("window_start"));
  }

  private static Map<String, Object> fromIceberg(Record r) {
    Map<String, Object> m = new LinkedHashMap<>();
    for (String c : Rows.metricColumns()) {
      Object o = r.getField(c);
      m.put(c, o instanceof OffsetDateTime t ? t.toInstant() : o);
    }
    return m;
  }

  private static Map<String, Object> fromReference(ZoneMetrics.Row r) {
    Map<String, Object> m = new LinkedHashMap<>();
    List<String> cols = Rows.metricColumns();
    Object[] values = Rows.metricValues(r);
    for (int i = 0; i < values.length; i++) {
      m.put(cols.get(i), values[i]);
    }
    return m;
  }

  private static Map<String, Object> fromRedis(Map<String, String> h) {
    Map<String, Object> m = new LinkedHashMap<>();
    for (Types.NestedField f : Tables.ZONE_METRICS_SCHEMA.columns()) {
      String s = h.get(f.name());
      m.put(f.name(), s == null ? null : parse(f.type(), s));
    }
    return m;
  }

  private static Object parse(Type t, String s) {
    return switch (t.typeId()) {
      case INTEGER -> Integer.valueOf(s);
      case LONG -> Long.valueOf(s);
      case DOUBLE -> Double.valueOf(s);
      case TIMESTAMP -> Instant.ofEpochMilli(Long.parseLong(s));
      default -> throw new IllegalArgumentException("unexpected column type " + t);
    };
  }

  private static List<String> eventIds(Catalog catalog, TableIdentifier id) throws Exception {
    List<String> ids = new ArrayList<>();
    try (CloseableIterable<Record> it =
        IcebergGenerics.read(catalog.loadTable(id)).select("event_id").build()) {
      it.forEach(r -> ids.add((String) r.getField("event_id")));
    }
    return ids;
  }

  static List<Record> read(Catalog catalog, TableIdentifier id) throws Exception {
    try (CloseableIterable<Record> it = IcebergGenerics.read(catalog.loadTable(id)).build()) {
      return StreamSupport.stream(it.spliterator(), false).collect(Collectors.toList());
    }
  }
}
