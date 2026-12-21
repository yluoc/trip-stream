package tripstream.tables;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.iceberg.types.Types;

/**
 * How a zone_metrics row is laid out in the serving stores: the Cassandra tables of
 * cassandra/migrations and Redis's {@code zone:<id>:latest} hashes. The stream, the batch publish
 * and the API's tests all write through these, so every writer produces the same shape. Row values
 * are plain Java values (Instant for timestamps) in {@link #columns()} order.
 */
public final class ServingStores {
  public static final String KEYSPACE = "tripstream";
  public static final String BY_ZONE = "zone_metrics_by_zone";
  public static final String BY_WINDOW = "zone_metrics_by_window";

  /**
   * Replaces the hash only if the incoming row is for a newer window, or for the same window with a
   * higher version (a later firing). So a re-fired older window, or a retry that lands after a
   * newer write, cannot overwrite what is there. Every accepted write resets the TTL. Arguments are
   * {@link #redisArgs}.
   */
  public static final String REDIS_SCRIPT =
      """
      local cur = redis.call('HMGET', KEYS[1], 'window_start', 'version')
      local ws, v = tonumber(ARGV[1]), tonumber(ARGV[2])
      if cur[1] then
        local cws, cv = tonumber(cur[1]), tonumber(cur[2])
        if cws > ws or (cws == ws and cv >= v) then return 0 end
      end
      redis.call('DEL', KEYS[1])
      redis.call('HSET', KEYS[1], 'version', ARGV[2], unpack(ARGV, 4))
      redis.call('PEXPIRE', KEYS[1], ARGV[3])
      return 1
      """;

  private ServingStores() {}

  /** The metric columns, named as in every store. */
  public static List<String> columns() {
    return Tables.ZONE_METRICS_SCHEMA.columns().stream().map(Types.NestedField::name).toList();
  }

  public static String insertByZone() {
    List<String> c = new ArrayList<>(columns());
    c.add("day");
    return insert(BY_ZONE, c);
  }

  public static String insertByWindow() {
    return insert(BY_WINDOW, columns());
  }

  /** The row's values plus its partition's day: the UTC day of window_start. */
  public static Object[] byZoneValues(Object[] values) {
    Object[] v = Arrays.copyOf(values, values.length + 1);
    Instant windowStart = (Instant) values[columns().indexOf("window_start")];
    v[values.length] = windowStart.atOffset(ZoneOffset.UTC).toLocalDate();
    return v;
  }

  public static String redisKey(int zone) {
    return "zone:" + zone + ":latest";
  }

  /**
   * window_start, version and TTL, then field/value pairs: timestamps as epoch milliseconds, null
   * metrics absent.
   */
  public static String[] redisArgs(Object[] values, long version, Duration ttl) {
    List<String> cols = columns();
    List<String> a = new ArrayList<>();
    a.add(Long.toString(((Instant) values[cols.indexOf("window_start")]).toEpochMilli()));
    a.add(Long.toString(version));
    a.add(Long.toString(ttl.toMillis()));
    for (int i = 0; i < values.length; i++) {
      Object v = values[i];
      if (v != null) {
        a.add(cols.get(i));
        a.add(v instanceof Instant t ? Long.toString(t.toEpochMilli()) : v.toString());
      }
    }
    return a.toArray(String[]::new);
  }

  private static String insert(String table, List<String> cols) {
    return "INSERT INTO "
        + table
        + " ("
        + String.join(", ", cols)
        + ") VALUES ("
        + String.join(", ", Collections.nCopies(cols.size(), "?"))
        + ")";
  }
}
