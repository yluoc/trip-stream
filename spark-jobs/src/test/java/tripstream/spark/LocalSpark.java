package tripstream.spark;

import java.util.Map;
import org.apache.spark.sql.SparkSession;

/** One local Spark session per test JVM, configured as in production. */
final class LocalSpark {
  private LocalSpark() {}

  static SparkSession get(Map<String, String> catalog) {
    return Sessions.builder(catalog)
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate();
  }
}
