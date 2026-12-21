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
    return RowFactory.create(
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
    return RowFactory.create(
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
    return RowFactory.create(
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
    return RowFactory.create(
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

  static Dataset<Row> events(SparkSession spark, List<Row> rows) {
    return spark.createDataFrame(rows, SparkSchemaUtil.convert(Tables.EVENT_SCHEMA));
  }

  static Dataset<Row> metrics(SparkSession spark, List<Row> rows) {
    return spark.createDataFrame(rows, SparkSchemaUtil.convert(Tables.ZONE_METRICS_SCHEMA));
  }
}
