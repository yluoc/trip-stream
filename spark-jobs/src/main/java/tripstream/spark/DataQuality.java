package tripstream.spark;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.to_date;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.List;
import java.util.Properties;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import tripstream.tables.Tables;

/**
 * Data-quality checks for one UTC day. Each is a SQL file in resources/dq returning one row (value,
 * rows) over the views {@link #views} registers, held to a bound. Blocking checks run before the
 * rebuild and stop the run; warnings run after parity_check and are only recorded and alerted on.
 */
final class DataQuality {
  enum Severity {
    BLOCKING,
    WARNING
  }

  /** A null value (not evaluable) passes. Bounds are inclusive. */
  record Check(String name, Severity severity, Double min, Double max) {
    boolean passes(Double value) {
      return value == null || (min == null || value >= min) && (max == null || value <= max);
    }

    Double threshold() {
      return min != null ? min : max;
    }

    String sql() {
      try (InputStream in = DataQuality.class.getResourceAsStream("/dq/" + name + ".sql")) {
        return new String(in.readAllBytes(), StandardCharsets.UTF_8);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  record Result(Check check, Double value, long rows) {
    boolean passed() {
      return check.passes(value);
    }
  }

  // Thresholds come from the 59 bootstrapped days of Jan-Feb 2025 (DESIGN.md, Data quality).
  static final List<Check> CHECKS =
      List.of(
          // Evaluable days: 0.946-1.107. Holidays sit lower (Jan 2: 0.78 against the Thursdays
          // after it); a day cut short by a lost hour range falls well below (Mar 1: 0.27).
          new Check("volume_vs_trailing_weekdays", Severity.BLOCKING, 0.7, null),
          new Check("duplicate_event_ids", Severity.BLOCKING, null, 0.0),
          new Check("required_fields_null", Severity.BLOCKING, null, 0.0),
          // Worst day 0.013%; TLC cleaning already drops waits beyond the 4 h trip span.
          new Check("wait_time_out_of_range", Severity.WARNING, null, 0.001),
          // Worst day 0.03%.
          new Check("speed_out_of_range", Severity.WARNING, null, 0.003),
          // Worst day 0.10% (near-zero distances make per-mile fares explode).
          new Check("fare_per_mile_out_of_range", Severity.WARNING, null, 0.005),
          // The default disorder profile sends 0.2% of events past L.
          new Check("late_share", Severity.WARNING, null, 0.01),
          new Check("parity_unexplained", Severity.WARNING, null, 0.0));

  private DataQuality() {}

  static List<Result> run(SparkSession spark, Settings s, LocalDate day, Severity severity)
      throws Exception {
    views(spark, s, day);
    List<Result> results =
        CHECKS.stream().filter(c -> c.severity() == severity).map(c -> evaluate(spark, c)).toList();
    Postgres.writeChecks(s, day, results);
    Metrics.pushChecks(s, day, results);
    for (Result r : results) {
      System.out.printf(
          "dq check=%s day=%s severity=%s value=%s threshold=%s rows=%d passed=%s%n",
          r.check().name(),
          day,
          severity.name().toLowerCase(),
          r.value(),
          r.check().threshold(),
          r.rows(),
          r.passed());
    }
    List<String> failed =
        results.stream().filter(r -> !r.passed()).map(r -> r.check().name()).toList();
    if (severity == Severity.BLOCKING && !failed.isEmpty()) {
      throw new IllegalStateException("blocking data-quality checks failed for " + day + failed);
    }
    return results;
  }

  static Result evaluate(SparkSession spark, Check c) {
    Row r = spark.sql(c.sql()).first();
    return new Result(
        c,
        r.isNullAt(0) ? null : r.getDouble(0),
        r.isNullAt(1) ? 0 : r.<Number>getAs(1).longValue());
  }

  /**
   * day_raw and day_late: the day's events_raw and events_late rows. trailing: both tables on the
   * same weekday in each of the four weeks before, with a {@code day} column. parity: the day's
   * parity_check counts (category, count).
   */
  static void views(SparkSession spark, Settings s, LocalDate day) {
    Dataset<Row> raw = spark.table(Sessions.name(Tables.EVENTS_RAW));
    Dataset<Row> late = spark.table(Sessions.name(Tables.EVENTS_LATE));
    raw.where(ZoneMetricsSql.inDay("event_time", day)).createOrReplaceTempView("day_raw");
    late.where(ZoneMetricsSql.inDay("event_time", day)).createOrReplaceTempView("day_late");
    Column weeksBefore = null;
    for (int w = 1; w <= 4; w++) {
      Column d = ZoneMetricsSql.inDay("event_time", day.minusWeeks(w));
      weeksBefore = weeksBefore == null ? d : weeksBefore.or(d);
    }
    raw.unionByName(late)
        .where(weeksBefore)
        .withColumn("day", to_date(col("event_time")))
        .createOrReplaceTempView("trailing");
    Properties p = new Properties();
    p.put("user", s.postgresUser());
    p.put("password", s.postgresPassword());
    spark
        .read()
        .jdbc(
            s.postgresUrl(),
            "(SELECT category, count FROM dq_results WHERE check_name = '"
                + ParityCheck.CHECK
                + "' AND day = DATE '"
                + day
                + "') parity",
            p)
        .createOrReplaceTempView("parity");
  }
}
