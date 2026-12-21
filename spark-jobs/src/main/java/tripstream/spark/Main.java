package tripstream.spark;

import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Map;
import org.apache.spark.sql.SparkSession;
import tripstream.tables.Catalogs;

/**
 * spark-submit entry point: {@code <command> --day YYYY-MM-DD | --files a.parquet,b.parquet}, plus
 * connection options (see {@link Settings}). Every command is idempotent.
 */
public final class Main {
  private Main() {}

  public static void main(String[] args) throws Exception {
    if (args.length == 0) {
      throw new IllegalArgumentException(
          "usage: bootstrap|rebuild-day|parity-check|rollups|publish-cassandra|maintenance ...");
    }
    String command = args[0];
    Map<String, String> o = Catalogs.options(Arrays.copyOfRange(args, 1, args.length));
    Settings s = Settings.from(o);
    try (SparkSession spark =
        Sessions.builder(s.catalog()).appName("tripstream-" + command).getOrCreate()) {
      switch (command) {
        case "bootstrap" ->
            Bootstrap.run(spark, Arrays.stream(o.get("files").split(",")).map(Path::of).toList());
        case "rebuild-day" -> RebuildDay.run(spark, s, day(o));
        case "parity-check" -> ParityCheck.run(spark, s, day(o));
        case "rollups" -> Rollups.run(spark, day(o));
        case "publish-cassandra" -> PublishCassandra.run(spark, s, day(o));
        case "maintenance" -> Maintenance.run(spark, day(o));
        default -> throw new IllegalArgumentException("unknown command " + command);
      }
    }
  }

  private static LocalDate day(Map<String, String> o) {
    return LocalDate.parse(o.get("day"));
  }
}
