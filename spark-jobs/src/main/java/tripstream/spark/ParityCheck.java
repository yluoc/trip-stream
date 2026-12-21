package tripstream.spark;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import tripstream.tables.Tables;

/**
 * Compares the stream's zone_metrics_5m rows for a day (the snapshot before the day's first
 * rebuild) with the rebuild, window by window. A window may differ only where events_late holds an
 * event for it: the stream dropped that event as too late, the rebuild counts it. Counts per
 * category go to dq_results; any unexplained window fails the check.
 */
final class ParityCheck {
  static final String CHECK = "zone_metrics_5m_parity";
  static final List<String> UNEXPLAINED =
      List.of("differs_unexplained", "rebuild_only_unexplained", "stream_only_unexplained");

  private ParityCheck() {}

  static void run(SparkSession spark, Settings s, LocalDate day) throws Exception {
    Map<String, Long> counts = categories(spark, s, day);
    Postgres.writeResults(s, CHECK, day, counts);
    System.out.printf("parity_check day=%s %s%n", day, counts);
    long unexplained = UNEXPLAINED.stream().mapToLong(c -> counts.getOrDefault(c, 0L)).sum();
    if (unexplained > 0) {
      throw new IllegalStateException(
          unexplained + " windows of " + day + " differ from the stream with no late event");
    }
  }

  static Map<String, Long> categories(SparkSession spark, Settings s, LocalDate day)
      throws Exception {
    String table = Sessions.name(Tables.ZONE_METRICS_5M);
    OptionalLong baseline =
        Postgres.baseline(s, day)
            .orElseThrow(() -> new IllegalStateException(day + " has not been rebuilt"));
    Dataset<Row> rebuilt = spark.table(table).where(ZoneMetricsSql.inDay("window_start", day));
    if (baseline.isPresent()
        && Spark3Util.loadIcebergTable(spark, table).snapshot(baseline.getAsLong()) == null) {
      return Map.of("baseline_expired", rebuilt.count());
    }
    Dataset<Row> stream =
        baseline.isEmpty()
            ? rebuilt.limit(0)
            : spark
                .sql("SELECT * FROM " + table + " VERSION AS OF " + baseline.getAsLong())
                .where(ZoneMetricsSql.inDay("window_start", day));
    if (stream.isEmpty()) {
      // Loaded by bootstrap, never streamed: nothing to compare against.
      return Map.of("no_stream_output", rebuilt.count());
    }
    Dataset<Row> lateEvents =
        spark
            .table(Sessions.name(Tables.EVENTS_LATE))
            .where(ZoneMetricsSql.inDay("event_time", day));
    return compare(spark, rebuilt, stream, lateEvents);
  }

  /** Window counts per category; the inputs are already restricted to one day. */
  static Map<String, Long> compare(
      SparkSession spark, Dataset<Row> rebuilt, Dataset<Row> stream, Dataset<Row> lateEvents) {
    rebuilt.createOrReplaceTempView("rebuilt_rows");
    stream.createOrReplaceTempView("stream_rows");
    lateEvents
        .where("event_type IN ('TripRequested', 'TripStarted', 'TripCompleted')")
        .selectExpr(
            "zone_id",
            "timestamp_millis(unix_millis(event_time) - pmod(unix_millis(event_time), 300000))"
                + " AS window_start")
        .distinct()
        .createOrReplaceTempView("late_windows");
    String same =
        Tables.ZONE_METRICS_SCHEMA.columns().stream()
            .map(f -> "r." + f.name() + " <=> s." + f.name())
            .collect(Collectors.joining(" AND "));
    Map<String, Long> counts = new TreeMap<>();
    for (Row r :
        spark
            .sql(
                """
                SELECT CASE
                         WHEN s.zone_id IS NULL AND l.zone_id IS NULL THEN 'rebuild_only_unexplained'
                         WHEN s.zone_id IS NULL THEN 'rebuild_only_late'
                         WHEN r.zone_id IS NULL THEN 'stream_only_unexplained'
                         WHEN %s THEN 'match'
                         WHEN l.zone_id IS NOT NULL THEN 'differs_late'
                         ELSE 'differs_unexplained'
                       END AS category,
                       count(*) AS windows
                FROM rebuilt_rows r
                FULL OUTER JOIN stream_rows s
                  ON r.zone_id = s.zone_id AND r.window_start = s.window_start
                LEFT JOIN late_windows l
                  ON l.zone_id = coalesce(r.zone_id, s.zone_id)
                 AND l.window_start = coalesce(r.window_start, s.window_start)
                GROUP BY 1
                """
                    .formatted(same))
            .collectAsList()) {
      counts.put(r.getString(0), r.getLong(1));
    }
    return counts;
  }
}
