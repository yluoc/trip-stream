package tripstream.spark;

import java.time.Instant;
import java.util.List;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import tripstream.tables.Tables;

/** Hand-built rows in the Iceberg tables' column order. */
final class Fixtures {
  private Fixtures() {}

  static Instant t(String hhmmss) {
    return Instant.parse("2025-01-15T" + hhmmss + "Z");
  }

  static Row requested(String id, String at, int zone) {
    return eventRow(
        id + "/req",
        id,
        "TripRequested",
        t(at),
        zone,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null);
  }

  static Row arrived(String id, String at, int zone) {
    return eventRow(
        id + "/arr",
        id,
        "DriverArrived",
        t(at),
        zone,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null);
  }

  static Row started(String id, String at, int zone, String requestedAt) {
    return eventRow(
        id + "/pu",
        id,
        "TripStarted",
        t(at),
        zone,
        t(requestedAt),
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null);
  }

  static Row completed(String id, String at, int zone, long fareCents, long tipsCents) {
    return eventRow(
        id + "/do",
        id,
        "TripCompleted",
        t(at),
        zone,
        null,
        1,
        1000,
        600,
        fareCents,
        0L,
        0L,
        0L,
        0L,
        tipsCents,
        900L);
  }

  /** Columns the builders leave out (those added later, e.g. shared_request) are null. */
  static Row eventRow(Object... values) {
    return RowFactory.create(java.util.Arrays.copyOf(values, Tables.EVENT_SCHEMA.columns().size()));
  }

  static Dataset<Row> events(SparkSession spark, List<Row> rows) {
    return spark.createDataFrame(rows, SparkSchemaUtil.convert(Tables.EVENT_SCHEMA));
  }

  static Dataset<Row> metrics(SparkSession spark, List<Row> rows) {
    return spark.createDataFrame(rows, SparkSchemaUtil.convert(Tables.ZONE_METRICS_SCHEMA));
  }
}
