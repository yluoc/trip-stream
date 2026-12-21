package tripstream.spark;

import java.time.LocalDate;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import tripstream.tables.Tables;

/**
 * Recomputes a closed UTC day's zone_metrics_5m from events_raw and events_late, and replaces the
 * day's rows in one commit. The day must be closed (DESIGN.md): nothing streams into it any more.
 */
final class RebuildDay {
  static final String DAY_PROPERTY = "tripstream.rebuild-day";

  private RebuildDay() {}

  static void run(SparkSession spark, Settings s, LocalDate day) throws Exception {
    String table = Sessions.name(Tables.ZONE_METRICS_5M);
    Snapshot before = Spark3Util.loadIcebergTable(spark, table).currentSnapshot();
    Postgres.recordBaseline(s, day, before == null ? null : before.snapshotId());
    compute(spark, day)
        .localCheckpoint()
        .writeTo(table)
        .option("distribution-mode", "hash")
        .option("snapshot-property." + DAY_PROPERTY, day.toString())
        // Partition-aligned (day(window_start)), so whole files are replaced.
        .overwrite(ZoneMetricsSql.inDay("window_start", day));
    Snapshot after = Spark3Util.loadIcebergTable(spark, table).currentSnapshot();
    System.out.printf(
        "rebuild_day day=%s snapshot=%d operation=%s added_records=%s deleted_records=%s%n",
        day,
        after.snapshotId(),
        after.operation(),
        after.summary().get("added-records"),
        after.summary().get("deleted-records"));
  }

  static Dataset<Row> compute(SparkSession spark, LocalDate day) {
    Dataset<Row> events =
        spark
            .table(Sessions.name(Tables.EVENTS_RAW))
            .unionByName(spark.table(Sessions.name(Tables.EVENTS_LATE)))
            .where(ZoneMetricsSql.inDay("event_time", day));
    return ZoneMetricsSql.fiveMinute(spark, events);
  }
}
