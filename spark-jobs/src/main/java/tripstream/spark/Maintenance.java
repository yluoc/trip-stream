package tripstream.spark;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import tripstream.tables.Tables;

/**
 * Per-table Iceberg maintenance after a day closes: compacts that day's partition (applying the
 * stream's equality deletes and the sort order), then rewrites position deletes and manifests,
 * expires snapshots and removes orphan files across the table.
 */
final class Maintenance {
  /**
   * Snapshots kept on streamed tables. Flink commits every checkpoint, so these grow by about 1,440
   * a day and every commit rewrites the list. Two days covers the day's rebuild and parity check
   * (which time-travels to the stream's snapshot), their retries and a rerun the next morning.
   * Backfills recompute from data, not from old snapshots, so they don't need more.
   */
  static final Duration STREAMED_RETENTION = Duration.ofDays(2);

  /** Rollups commit once a day per run; two weeks of history costs a few dozen snapshots. */
  static final Duration ROLLUP_RETENTION = Duration.ofDays(14);

  /**
   * Files no snapshot references are deleted only past this age, so a commit in flight (a
   * checkpoint, a long bootstrap) never loses files it wrote but hasn't committed yet.
   */
  static final Duration ORPHAN_AGE = Duration.ofDays(3);

  record Target(TableIdentifier id, String dayColumn, boolean sorted, Duration retention) {}

  static final List<Target> TARGETS =
      List.of(
          new Target(Tables.EVENTS_RAW, "event_time", true, STREAMED_RETENTION),
          new Target(Tables.EVENTS_LATE, "event_time", true, STREAMED_RETENTION),
          new Target(Tables.ZONE_METRICS_5M, "window_start", true, STREAMED_RETENTION),
          new Target(Tables.ZONE_METRICS_HOURLY, "hour_start", false, ROLLUP_RETENTION),
          new Target(Tables.ZONE_METRICS_DAILY, null, false, ROLLUP_RETENTION));

  private Maintenance() {}

  static void run(SparkSession spark, LocalDate day) {
    Instant now = Instant.now();
    for (Target t : TARGETS) {
      String name = t.id().toString();
      String where =
          t.dayColumn() == null
              ? ""
              : ", where => \"%s >= TIMESTAMP '%s' AND %s < TIMESTAMP '%s'\""
                  .formatted(
                      t.dayColumn(),
                      ZoneMetricsSql.start(day),
                      t.dayColumn(),
                      ZoneMetricsSql.start(day.plusDays(1)));
      // A closed day's partition is rewritten whole: it applies every delete file, leaves one
      // sorted file per target size, and drops deletes that no longer match any row.
      call(
          spark,
          t,
          "rewrite_data_files",
          "table => '%s', strategy => '%s'%s, options => map('rewrite-all', 'true',"
                  .formatted(name, t.sorted() ? "sort" : "binpack", where)
              + " 'remove-dangling-deletes', 'true')");
      call(spark, t, "rewrite_position_delete_files", "table => '%s'".formatted(name));
      call(spark, t, "rewrite_manifests", "table => '%s'".formatted(name));
      call(
          spark,
          t,
          "expire_snapshots",
          "table => '%s', older_than => TIMESTAMP '%s', retain_last => 1"
              .formatted(name, now.minus(t.retention())));
      call(
          spark,
          t,
          "remove_orphan_files",
          // Prefix listing goes through the table's S3FileIO; the default lists via Hadoop,
          // which has no s3:// filesystem in this image.
          "table => '%s', older_than => TIMESTAMP '%s', prefix_listing => true"
              .formatted(name, now.minus(ORPHAN_AGE)));
    }
  }

  private static void call(SparkSession spark, Target t, String procedure, String args) {
    long started = System.nanoTime();
    List<Row> out =
        spark
            .sql(
                "CALL %s.system.%s(%s)".formatted(tripstream.tables.Catalogs.NAME, procedure, args))
            .collectAsList();
    String result =
        procedure.equals("remove_orphan_files")
            ? "orphan_files=" + out.size()
            : out.isEmpty() ? "" : rowString(out.get(0));
    System.out.printf(
        "maintenance table=%s %s %s seconds=%.1f%n",
        t.id().name(), procedure, result, (System.nanoTime() - started) / 1e9);
  }

  private static String rowString(Row r) {
    StringBuilder b = new StringBuilder();
    for (int i = 0; i < r.length(); i++) {
      b.append(i == 0 ? "" : " ")
          .append(r.schema().fields()[i].name())
          .append('=')
          .append(r.get(i));
    }
    return b.toString();
  }
}
