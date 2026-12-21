package tripstream.freshness;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import io.lettuce.core.KeyScanCursor;
import io.lettuce.core.RedisClient;
import io.lettuce.core.ScanArgs;
import io.lettuce.core.ScanCursor;
import io.lettuce.core.api.sync.RedisCommands;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.exporter.httpserver.HTTPServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import tripstream.tables.Catalogs;
import tripstream.tables.Tables;

/**
 * Serves the end of the newest 5-minute window each store holds, as {@code
 * tripstream_store_newest_window_end_seconds{store}}; freshness is the replay clock minus it (a
 * recording rule in deploy/prometheus/rules.yml). A store that can't be read keeps its last value,
 * so an outage shows as growing staleness, and {@code tripstream_store_probe_success} is 0.
 */
public final class FreshnessExporter {
  /** TLC zone ids run 1..265; Cassandra is read one (zone, day) partition at a time. */
  static final int MAX_ZONE = 265;

  private static final Gauge NEWEST =
      Gauge.builder()
          .name("tripstream_store_newest_window_end_seconds")
          .help("End (Unix time) of the newest zone_metrics window the store holds.")
          .labelNames("store")
          .register();
  private static final Gauge PROBE_OK =
      Gauge.builder()
          .name("tripstream_store_probe_success")
          .help("1 if the store answered the last probe.")
          .labelNames("store")
          .register();

  /** Each store's newest window end so far; absent until the store has shown one. */
  private static final Map<String, Instant> SEEN = new java.util.concurrent.ConcurrentHashMap<>();

  private FreshnessExporter() {}

  public static void main(String[] args) throws Exception {
    Map<String, String> o = Catalogs.options(args);
    long intervalS = Long.parseLong(o.getOrDefault("interval-s", "15"));
    HTTPServer.builder().port(Integer.parseInt(o.getOrDefault("port", "9465"))).buildAndStart();
    var catalog = Catalogs.load(Catalogs.fromOptions(o));
    RedisCommands<String, String> redis =
        RedisClient.create(o.getOrDefault("redis", "redis://redis:6379")).connect().sync();
    String[] cassandra = o.getOrDefault("cassandra", "cassandra:9042").split(":");
    CqlSession cql =
        CqlSession.builder()
            .addContactPoint(new InetSocketAddress(cassandra[0], Integer.parseInt(cassandra[1])))
            .withLocalDatacenter(o.getOrDefault("cassandra-datacenter", "datacenter1"))
            .build();
    Executors.newSingleThreadScheduledExecutor()
        .scheduleWithFixedDelay(
            () -> {
              probe("iceberg", () -> iceberg(catalog.loadTable(Tables.ZONE_METRICS_5M), last()));
              probe("redis", () -> redis(redis));
              probe("cassandra", () -> cassandra(cql, last()));
            },
            0,
            intervalS,
            TimeUnit.SECONDS);
  }

  @FunctionalInterface
  interface Newest {
    Optional<Instant> get() throws Exception;
  }

  private static void probe(String store, Newest newest) {
    try {
      newest
          .get()
          .ifPresent(
              t -> {
                SEEN.put(store, t);
                NEWEST.labelValues(store).set(t.toEpochMilli() / 1000.0);
              });
      PROBE_OK.labelValues(store).set(1);
    } catch (Exception e) {
      PROBE_OK.labelValues(store).set(0);
      System.err.println(store + ": " + e);
    }
  }

  /** The newest window end any store has shown, which bounds where the others can be. */
  private static Optional<Instant> last() {
    return SEEN.values().stream().max(Instant::compareTo);
  }

  /**
   * From the data files' upper bounds on window_end, not a query: planning reads only manifests.
   * With a hint, files whose windows all start more than a day before it are pruned.
   */
  static Optional<Instant> iceberg(Table table, Optional<Instant> hint) throws IOException {
    table.refresh();
    TableScan scan = table.newScan().includeColumnStats();
    if (hint.isPresent()) {
      long micros = ChronoUnit.MICROS.between(Instant.EPOCH, hint.get().minus(1, ChronoUnit.DAYS));
      scan = scan.filter(Expressions.greaterThanOrEqual("window_start", micros));
    }
    int windowEnd = table.schema().findField("window_end").fieldId();
    long newest = Long.MIN_VALUE;
    try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
      for (FileScanTask t : tasks) {
        ByteBuffer upper =
            t.file().upperBounds() == null ? null : t.file().upperBounds().get(windowEnd);
        if (upper != null) {
          long v = Conversions.<Long>fromByteBuffer(Types.TimestampType.withZone(), upper);
          newest = Math.max(newest, v);
        }
      }
    }
    return newest == Long.MIN_VALUE
        ? Optional.empty()
        : Optional.of(Instant.EPOCH.plus(newest, ChronoUnit.MICROS));
  }

  /** Each zone's hash holds its newest window; window_end is epoch milliseconds. */
  static Optional<Instant> redis(RedisCommands<String, String> redis) {
    long newest = Long.MIN_VALUE;
    ScanArgs match = ScanArgs.Builder.matches("zone:*:latest").limit(1000);
    ScanCursor cursor = ScanCursor.INITIAL;
    do {
      KeyScanCursor<String> page = redis.scan(cursor, match);
      for (String key : page.getKeys()) {
        String end = redis.hget(key, "window_end");
        if (end != null) {
          newest = Math.max(newest, Long.parseLong(end));
        }
      }
      cursor = page;
    } while (!cursor.isFinished());
    return newest == Long.MIN_VALUE ? Optional.empty() : Optional.of(Instant.ofEpochMilli(newest));
  }

  /**
   * zone_metrics_by_zone is clustered newest first, so each (zone, day) partition's first row is
   * its newest window. Reads the days from the hint's day back one day and forward one, since a
   * store can be behind the others or the stream can have crossed midnight since the hint.
   */
  static Optional<Instant> cassandra(CqlSession s, Optional<Instant> hint) {
    if (hint.isEmpty()) {
      return Optional.empty();
    }
    LocalDate d = LocalDate.ofInstant(hint.get(), ZoneOffset.UTC);
    PreparedStatement newestInPartition =
        s.prepare(
            "SELECT window_end FROM tripstream.zone_metrics_by_zone"
                + " WHERE zone_id = ? AND day = ? LIMIT 1");
    List<CompletionStage<AsyncResultSet>> reads = new ArrayList<>();
    for (LocalDate day : List.of(d.minusDays(1), d, d.plusDays(1))) {
      for (int zone = 1; zone <= MAX_ZONE; zone++) {
        reads.add(s.executeAsync(newestInPartition.bind(zone, day)));
      }
    }
    Instant newest = null;
    for (CompletionStage<AsyncResultSet> r : reads) {
      Row row = r.toCompletableFuture().join().one();
      Instant end = row == null ? null : row.getInstant(0);
      if (end != null && (newest == null || end.isAfter(newest))) {
        newest = end;
      }
    }
    return Optional.ofNullable(newest);
  }
}
