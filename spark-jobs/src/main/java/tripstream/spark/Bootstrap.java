package tripstream.spark;

import static org.apache.spark.sql.functions.col;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import tripstream.tables.Tables;

/**
 * Loads TLC months into events_raw at a scale the replayer can't reach: every event of every kept
 * trip, derived as the Go replayer derives them. A file's rows replace whatever an earlier load or
 * replay of the same file wrote (matched by the trip_id prefix, which is the file's hash): a
 * row-level delete, then an append.
 */
final class Bootstrap {
  /** The columns read, in {@link Tlc.Raw} order, with the Parquet types the Go reader checks. */
  private static final List<Map.Entry<String, DataType>> COLUMNS =
      List.of(
          Map.entry("hvfhs_license_num", DataTypes.StringType),
          Map.entry("request_datetime", DataTypes.TimestampNTZType),
          Map.entry("on_scene_datetime", DataTypes.TimestampNTZType),
          Map.entry("pickup_datetime", DataTypes.TimestampNTZType),
          Map.entry("dropoff_datetime", DataTypes.TimestampNTZType),
          Map.entry("PULocationID", DataTypes.IntegerType),
          Map.entry("DOLocationID", DataTypes.IntegerType),
          Map.entry("trip_miles", DataTypes.DoubleType),
          Map.entry("trip_time", DataTypes.LongType),
          Map.entry("base_passenger_fare", DataTypes.DoubleType),
          Map.entry("tolls", DataTypes.DoubleType),
          Map.entry("bcf", DataTypes.DoubleType),
          Map.entry("sales_tax", DataTypes.DoubleType),
          Map.entry("congestion_surcharge", DataTypes.DoubleType),
          Map.entry("airport_fee", DataTypes.DoubleType),
          Map.entry("tips", DataTypes.DoubleType),
          Map.entry("driver_pay", DataTypes.DoubleType),
          Map.entry("cbd_congestion_fee", DataTypes.DoubleType),
          Map.entry("shared_request_flag", DataTypes.StringType));

  private Bootstrap() {}

  static void run(SparkSession spark, List<Path> files) throws Exception {
    String table = Sessions.name(Tables.EVENTS_RAW);
    for (Path file : files) {
      long started = System.nanoTime();
      String sha = sha256(file);
      String prefix = sha.substring(0, 12) + "-";
      long rows = spark.read().parquet(file.toString()).count();
      // Not overwrite-by-filter (one commit): Iceberg applies it only by dropping whole data
      // files, and refuses files that mix this file's rows with others', which streamed files
      // and days compacted across a month boundary do. DELETE drops whole files where it can and
      // rewrites the rest; a crash between the two commits is repaired by running again.
      spark.sql("DELETE FROM " + table + " WHERE trip_id LIKE '" + prefix + "%'");
      events(spark, file.toString(), sha)
          .writeTo(table)
          // Cluster by day and the table's sort order instead of one file per task and day.
          .option("distribution-mode", "hash")
          .option("snapshot-property.tripstream.bootstrap-file", file.getFileName() + "@" + sha)
          .append();
      Snapshot snap = Spark3Util.loadIcebergTable(spark, table).currentSnapshot();
      long trips =
          spark
              .table(table)
              .where(col("trip_id").startsWith(prefix))
              .where(col("event_type").equalTo("TripRequested"))
              .count();
      System.out.printf(
          "bootstrap file=%s rows=%d trips=%d events=%s input_bytes=%d output_bytes=%s"
              + " operation=%s seconds=%.1f%n",
          file.getFileName(),
          rows,
          trips,
          snap.summary().get("added-records"),
          Files.size(file),
          snap.summary().get("added-files-size"),
          snap.operation(),
          (System.nanoTime() - started) / 1e9);
    }
  }

  /** The file's events as rows of {@code Tables.EVENT_SCHEMA}. */
  static Dataset<Row> events(SparkSession spark, String path, String sha) {
    Dataset<Row> raw = spark.read().parquet(path);
    checkSchema(raw.schema());
    StructType eventType = SparkSchemaUtil.convert(Tables.EVENT_SCHEMA);
    int n = COLUMNS.size();
    Column[] cols = new Column[n + 1];
    for (int i = 0; i < n; i++) {
      cols[i] = col(COLUMNS.get(i).getKey());
    }
    // The row's position in the file, counting every row (trip ids index all rows, kept or not).
    cols[n] = col("_metadata.row_index");
    return raw.select(cols)
        .flatMap(
            (FlatMapFunction<Row, Row>)
                r -> {
                  Tlc.Trip t = Tlc.clean(raw(r), Tlc.tripId(sha, r.getLong(n)));
                  return t == null ? Collections.emptyIterator() : Tlc.events(t).iterator();
                },
            Encoders.row(eventType));
  }

  private static Tlc.Raw raw(Row r) {
    return new Tlc.Raw(
        r.getAs(0),
        r.getAs(1),
        r.getAs(2),
        r.getAs(3),
        r.getAs(4),
        r.getAs(5),
        r.getAs(6),
        r.getAs(7),
        r.getAs(8),
        r.getAs(9),
        r.getAs(10),
        r.getAs(11),
        r.getAs(12),
        r.getAs(13),
        r.getAs(14),
        r.getAs(15),
        r.getAs(16),
        r.getAs(17),
        r.getAs(18));
  }

  /** Fails on a TLC format change instead of converting silently, as the Go reader does. */
  static void checkSchema(StructType schema) {
    for (Map.Entry<String, DataType> c : COLUMNS) {
      StructField f =
          java.util.Arrays.stream(schema.fields())
              .filter(x -> x.name().equals(c.getKey()))
              .findFirst()
              .orElseThrow(() -> new IllegalStateException("column " + c.getKey() + " missing"));
      if (!f.dataType().equals(c.getValue())) {
        throw new IllegalStateException(
            "column " + c.getKey() + " is " + f.dataType() + ", want " + c.getValue());
      }
    }
  }

  static String sha256(Path file) throws IOException {
    MessageDigest md;
    try {
      md = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
    try (InputStream in = Files.newInputStream(file)) {
      byte[] buf = new byte[1 << 20];
      for (int n; (n = in.read(buf)) > 0; ) {
        md.update(buf, 0, n);
      }
    }
    return HexFormat.of().formatHex(md.digest());
  }
}
