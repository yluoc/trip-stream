package tripstream.spark;

import java.util.Map;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.spark.sql.SparkSession;
import tripstream.tables.Catalogs;

/** Spark sessions on the shared Iceberg catalog, registered under its own name. */
final class Sessions {
  private Sessions() {}

  /** The master comes from spark-submit, or from the caller in tests. */
  static SparkSession.Builder builder(Map<String, String> catalog) {
    String prefix = "spark.sql.catalog." + Catalogs.NAME;
    SparkSession.Builder b =
        SparkSession.builder()
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config(prefix, "org.apache.iceberg.spark.SparkCatalog")
            .config(prefix + ".catalog-impl", Catalogs.IMPL)
            // Every timestamp is a UTC instant; TIMESTAMP literals and day boundaries are UTC.
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.datetime.java8API.enabled", "true")
            // TLC columns are naive (isAdjustedToUTC=false); read them as such, never shifted.
            .config("spark.sql.parquet.inferTimestampNTZ.enabled", "true");
    catalog.forEach((k, v) -> b.config(prefix + "." + k, v));
    return b;
  }

  static String name(TableIdentifier id) {
    return Catalogs.NAME + "." + id;
  }
}
