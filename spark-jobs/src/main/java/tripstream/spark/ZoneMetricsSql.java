package tripstream.spark;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * The zone metrics of flink-jobs' ZoneMetrics in Spark SQL, for rebuilding closed days. Every
 * expression mirrors the Java one, including its double arithmetic, so a window rebuilt from the
 * same events is bit-for-bit the row Flink wrote; parity_check counts any window where it isn't.
 */
final class ZoneMetricsSql {
  private ZoneMetricsSql() {}

  static Instant start(LocalDate day) {
    return day.atStartOfDay(ZoneOffset.UTC).toInstant();
  }

  static Column inDay(String column, LocalDate day) {
    Column c = org.apache.spark.sql.functions.col(column);
    return c.geq(org.apache.spark.sql.functions.lit(start(day)))
        .and(c.lt(org.apache.spark.sql.functions.lit(start(day.plusDays(1)))));
  }

  /**
   * 5-minute rows, in {@code Tables.ZONE_METRICS_SCHEMA} column order, from events in that schema.
   * Copies of an event (same event_id) count once. DriverArrived changes no metric and opens no
   * window, as in the stream.
   */
  static Dataset<Row> fiveMinute(SparkSession spark, Dataset<Row> events) {
    events.dropDuplicates("event_id").createOrReplaceTempView("metric_events");
    return spark.sql(
        """
        WITH e AS (
          SELECT zone_id, event_type, event_time, request_time, base_fare_cents, tips_cents,
                 timestamp_millis(unix_millis(event_time) - pmod(unix_millis(event_time), 300000))
                   AS window_start
          FROM metric_events
          WHERE event_type IN ('TripRequested', 'TripStarted', 'TripCompleted')
        ),
        a AS (
          SELECT zone_id, window_start,
                 count_if(event_type = 'TripRequested') AS requests,
                 count_if(event_type = 'TripStarted') AS pickups,
                 -- Java long division of milliseconds, truncated toward zero.
                 sort_array(collect_list(CASE WHEN event_type = 'TripStarted' THEN
                   CAST((unix_millis(event_time) - unix_millis(request_time)) div 1000 AS INT)
                 END)) AS waits,
                 count_if(event_type = 'TripCompleted') AS completions,
                 coalesce(sum(CASE WHEN event_type = 'TripCompleted' THEN base_fare_cents END), 0)
                   AS fare_sum_cents,
                 coalesce(sum(CASE WHEN event_type = 'TripCompleted' THEN tips_cents END), 0)
                   AS tips_sum_cents
          FROM e
          GROUP BY zone_id, window_start
        )
        SELECT zone_id,
               window_start,
               window_start + INTERVAL 5 MINUTES AS window_end,
               requests,
               pickups,
               -- Nearest rank, as ZoneMetrics.nearestRank: ceil(p / 100.0 * n) in double.
               CASE WHEN size(waits) > 0
                 THEN element_at(waits, greatest(CAST(ceil(0.5D * size(waits)) AS INT), 1)) END
                 AS wait_p50_s,
               CASE WHEN size(waits) > 0
                 THEN element_at(waits, greatest(CAST(ceil(0.9D * size(waits)) AS INT), 1)) END
                 AS wait_p90_s,
               completions,
               CASE WHEN completions > 0 THEN CAST(requests AS DOUBLE) / completions END
                 AS demand_supply_proxy_ratio,
               fare_sum_cents,
               CASE WHEN completions > 0
                 THEN (2 * fare_sum_cents + completions) div (2 * completions) END
                 AS mean_fare_cents,
               tips_sum_cents
        FROM a
        """);
  }

  /** Hourly or daily rows from 5-minute rows; {@code period} is a SQL expression over them. */
  static Dataset<Row> rollup(
      SparkSession spark, Dataset<Row> fiveMinute, String periodColumn, String periodExpr) {
    fiveMinute.createOrReplaceTempView("five_minute");
    return spark.sql(
        """
        WITH a AS (
          SELECT zone_id, %s AS %s,
                 sum(requests) AS requests,
                 sum(pickups) AS pickups,
                 sum(completions) AS completions,
                 sum(fare_sum_cents) AS fare_sum_cents,
                 -- Null if any 5-minute row is (it missed part of its window).
                 CASE WHEN count(tips_sum_cents) = count(*) THEN sum(tips_sum_cents) END
                   AS tips_sum_cents
          FROM five_minute
          GROUP BY 1, 2
        )
        SELECT zone_id, %s, requests, pickups, completions,
               CASE WHEN completions > 0 THEN CAST(requests AS DOUBLE) / completions END
                 AS demand_supply_proxy_ratio,
               fare_sum_cents,
               CASE WHEN completions > 0
                 THEN (2 * fare_sum_cents + completions) div (2 * completions) END
                 AS mean_fare_cents,
               tips_sum_cents
        FROM a
        """
            .formatted(periodExpr, periodColumn, periodColumn));
  }
}
