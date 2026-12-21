package tripstream.spark;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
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
          "usage: bootstrap|dq-blocking|rebuild-day|parity-check|dq-warnings|rollups"
              + "|publish-cassandra|maintenance ...");
    }
    String command = args[0];
    Map<String, String> o = Catalogs.options(Arrays.copyOfRange(args, 1, args.length));
    Settings s = Settings.from(o);
    LocalDate day = o.containsKey("day") ? LocalDate.parse(o.get("day")) : null;
    Instant started = Instant.now();
    boolean ok = false;
    try (SparkSession spark =
        Sessions.builder(s.catalog()).appName("tripstream-" + command).getOrCreate()) {
      switch (command) {
        case "bootstrap" ->
            Bootstrap.run(spark, Arrays.stream(o.get("files").split(",")).map(Path::of).toList());
        case "dq-blocking" ->
            DataQuality.run(spark, s, required(day), DataQuality.Severity.BLOCKING);
        case "rebuild-day" -> RebuildDay.run(spark, s, required(day));
        case "parity-check" -> ParityCheck.run(spark, s, required(day));
        case "dq-warnings" ->
            DataQuality.run(spark, s, required(day), DataQuality.Severity.WARNING);
        case "rollups" -> Rollups.run(spark, required(day));
        case "publish-cassandra" -> PublishCassandra.run(spark, s, required(day));
        case "maintenance" -> Maintenance.run(spark, required(day));
        default -> throw new IllegalArgumentException("unknown command " + command);
      }
      ok = true;
    } finally {
      Instant ended = Instant.now();
      Metrics.pushRun(s, command, day, Duration.between(started, ended), ok, ended);
    }
  }

  private static LocalDate required(LocalDate day) {
    if (day == null) {
      throw new IllegalArgumentException("--day YYYY-MM-DD is required");
    }
    return day;
  }
}
