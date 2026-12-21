package tripstream.spark;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import org.apache.spark.api.java.function.ForeachPartitionFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.SparkSession;
import tripstream.tables.Tables;

/**
 * Makes both Cassandra tables hold exactly the day's rebuilt 5-minute rows: upserts every row and
 * deletes windows the stream wrote that the rebuild doesn't have. Writes carry one timestamp, taken
 * when the run starts, so they replace the stream's cells and a later publish replaces these.
 *
 * <p>The Java driver from executors rather than the Spark Cassandra connector: the connector stops
 * at Spark 3.5.
 */
final class PublishCassandra {
  static final String KEYSPACE = "tripstream";
  private static final int IN_FLIGHT = 64;

  private PublishCassandra() {}

  static void run(SparkSession spark, Settings s, LocalDate day) throws Exception {
    long timestamp = Instant.now().toEpochMilli() * 1000;
    Dataset<org.apache.spark.sql.Row> rows =
        spark
            .table(Sessions.name(Tables.ZONE_METRICS_5M))
            .where(ZoneMetricsSql.inDay("window_start", day));
    Set<List<Object>> rebuilt = new HashSet<>();
    for (org.apache.spark.sql.Row r : rows.select("zone_id", "window_start").collectAsList()) {
      rebuilt.add(List.of(r.getInt(0), r.<Instant>getAs(1)));
    }
    int deleted = deleteStale(s, day, rebuilt, timestamp);
    List<String> cols = Tables.ZONE_METRICS_SCHEMA.columns().stream().map(f -> f.name()).toList();
    String contact = s.cassandraContactPoint();
    String dc = s.cassandraDatacenter();
    rows.foreachPartition(
        (ForeachPartitionFunction<org.apache.spark.sql.Row>)
            it -> upsert(contact, dc, cols, timestamp, it));
    System.out.printf(
        "publish_cassandra day=%s rows=%d deleted_stale=%d timestamp=%d%n",
        day, rebuilt.size(), deleted, timestamp);
  }

  private static int deleteStale(
      Settings s, LocalDate day, Set<List<Object>> rebuilt, long timestamp) {
    int deleted = 0;
    try (CqlSession c = session(s.cassandraContactPoint(), s.cassandraDatacenter())) {
      PreparedStatement select =
          c.prepare("SELECT zone_id FROM zone_metrics_by_window WHERE window_start = ?");
      PreparedStatement delByWindow =
          c.prepare("DELETE FROM zone_metrics_by_window WHERE window_start = ? AND zone_id = ?");
      PreparedStatement delByZone =
          c.prepare(
              "DELETE FROM zone_metrics_by_zone WHERE zone_id = ? AND day = ? AND window_start = ?");
      Instant end = ZoneMetricsSql.start(day.plusDays(1));
      for (Instant w = ZoneMetricsSql.start(day); w.isBefore(end); w = w.plusSeconds(300)) {
        for (Row r : c.execute(select.bind(w))) {
          int zone = r.getInt(0);
          if (!rebuilt.contains(List.of(zone, w))) {
            c.execute(delByWindow.bind(w, zone).setQueryTimestamp(timestamp));
            c.execute(delByZone.bind(zone, day, w).setQueryTimestamp(timestamp));
            deleted++;
          }
        }
      }
    }
    return deleted;
  }

  private static void upsert(
      String contact,
      String dc,
      List<String> cols,
      long timestamp,
      Iterator<org.apache.spark.sql.Row> rows)
      throws InterruptedException {
    try (CqlSession c = session(contact, dc)) {
      List<String> withDay = new ArrayList<>(cols);
      withDay.add("day");
      PreparedStatement byZone = c.prepare(insert("zone_metrics_by_zone", withDay));
      PreparedStatement byWindow = c.prepare(insert("zone_metrics_by_window", cols));
      Semaphore inFlight = new Semaphore(IN_FLIGHT);
      List<CompletableFuture<?>> pending = new ArrayList<>();
      while (rows.hasNext()) {
        org.apache.spark.sql.Row r = rows.next();
        Object[] values = new Object[cols.size()];
        for (int i = 0; i < values.length; i++) {
          values[i] = r.get(i);
        }
        Object[] zoneValues = java.util.Arrays.copyOf(values, values.length + 1);
        zoneValues[values.length] = r.<Instant>getAs(1).atOffset(ZoneOffset.UTC).toLocalDate();
        for (var st :
            List.of(
                byZone.bind(zoneValues).setQueryTimestamp(timestamp),
                byWindow.bind(values).setQueryTimestamp(timestamp))) {
          inFlight.acquire();
          pending.add(
              c.executeAsync(st)
                  .toCompletableFuture()
                  .whenComplete((ok, err) -> inFlight.release()));
        }
      }
      CompletableFuture.allOf(pending.toArray(CompletableFuture[]::new)).join();
    }
  }

  private static CqlSession session(String contact, String dc) {
    String[] hostPort = contact.split(":");
    ClassLoader cl = PublishCassandra.class.getClassLoader();
    return CqlSession.builder()
        .addContactPoint(new InetSocketAddress(hostPort[0], Integer.parseInt(hostPort[1])))
        .withLocalDatacenter(dc)
        .withKeyspace(KEYSPACE)
        .withClassLoader(cl)
        .withConfigLoader(
            DriverConfigLoader.programmaticBuilder(cl)
                .withString(DefaultDriverOption.REQUEST_CONSISTENCY, "LOCAL_ONE")
                .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofSeconds(10))
                .build())
        .build();
  }

  private static String insert(String table, List<String> cols) {
    return "INSERT INTO "
        + table
        + " ("
        + String.join(", ", cols)
        + ") VALUES ("
        + String.join(", ", Collections.nCopies(cols.size(), "?"))
        + ")";
  }
}
