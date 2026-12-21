package tripstream.spark;

import java.time.LocalDate;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import tripstream.tables.Tables;

/** Rebuilds the day's hourly and daily rollups from its 5-minute rows. */
final class Rollups {
  private Rollups() {}

  static void run(SparkSession spark, LocalDate day) throws Exception {
    Dataset<Row> five =
        spark
            .table(Sessions.name(Tables.ZONE_METRICS_5M))
            .where(ZoneMetricsSql.inDay("window_start", day));
    ZoneMetricsSql.rollup(spark, five, "hour_start", "date_trunc('HOUR', window_start)")
        .writeTo(Sessions.name(Tables.ZONE_METRICS_HOURLY))
        .overwrite(ZoneMetricsSql.inDay("hour_start", day));
    // Unpartitioned, so the day's rows can't be replaced by dropping files: merge them instead.
    ZoneMetricsSql.rollup(spark, five, "day", "to_date(window_start)")
        .createOrReplaceTempView("daily_rollup");
    spark.sql(
        """
        MERGE INTO %s t
        USING daily_rollup s
        ON t.zone_id = s.zone_id AND t.day = s.day
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE AND t.day = DATE '%s' THEN DELETE
        """
            .formatted(Sessions.name(Tables.ZONE_METRICS_DAILY), day));
    System.out.printf("rollups day=%s%n", day);
  }
}
