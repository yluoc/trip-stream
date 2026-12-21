package tripstream.flink;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.ThreadSafeSimpleCounter;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import tripstream.tables.ServingStores;

/**
 * Writes each metrics row to both Cassandra tables (cassandra/migrations) as prepared upserts. A
 * write is keyed by its primary key and carries its {@link WriteVersions} version as the cell
 * timestamp, so repeating it, retrying it, or replaying it after a restart leaves the same row.
 */
final class CassandraUpserts extends RichAsyncFunction<ZoneMetrics.Row, Void> {
  private final String contactPoint;
  private final String datacenter;

  private transient CqlSession session;
  private transient PreparedStatement byZone;
  private transient PreparedStatement byWindow;
  private transient ScheduledExecutorService retries;
  private transient WriteVersions versions;
  private transient Counter retried;

  CassandraUpserts(String contactPoint, String datacenter) {
    this.contactPoint = contactPoint;
    this.datacenter = datacenter;
  }

  @Override
  public void open(OpenContext ctx) {
    String[] hostPort = contactPoint.split(":");
    ClassLoader cl = getClass().getClassLoader();
    session =
        CqlSession.builder()
            .addContactPoint(new InetSocketAddress(hostPort[0], Integer.parseInt(hostPort[1])))
            .withLocalDatacenter(datacenter)
            .withKeyspace(ServingStores.KEYSPACE)
            .withClassLoader(cl)
            .withConfigLoader(
                DriverConfigLoader.programmaticBuilder(cl)
                    // One node: ONE is the only level that is available whenever the node is.
                    .withString(DefaultDriverOption.REQUEST_CONSISTENCY, "LOCAL_ONE")
                    .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofSeconds(5))
                    // The driver's default waits up to 60 s between reconnection attempts.
                    .withDuration(
                        DefaultDriverOption.RECONNECTION_MAX_DELAY, RetryForever.MAX_BACKOFF)
                    .build())
            .build();
    byZone = session.prepare(ServingStores.insertByZone());
    byWindow = session.prepare(ServingStores.insertByWindow());
    retries = Executors.newSingleThreadScheduledExecutor();
    versions = new WriteVersions();
    retried =
        getRuntimeContext()
            .getMetricGroup()
            .counter("cassandraRetries", new ThreadSafeSimpleCounter());
  }

  @Override
  public void asyncInvoke(ZoneMetrics.Row row, ResultFuture<Void> out) {
    long version = versions.next();
    Object[] values = Rows.metricValues(row);
    BoundStatement zone =
        byZone
            .bind(ServingStores.byZoneValues(values))
            .setQueryTimestamp(version)
            .setIdempotent(true);
    BoundStatement window = byWindow.bind(values).setQueryTimestamp(version).setIdempotent(true);
    RetryForever.run(
        "cassandra upsert zone " + row.zoneId() + " window " + row.windowStart(),
        () ->
            CompletableFuture.allOf(
                session.executeAsync(zone).toCompletableFuture(),
                session.executeAsync(window).toCompletableFuture()),
        retries,
        retried,
        () -> out.complete(Collections.emptyList()));
  }

  @Override
  public void close() {
    if (retries != null) {
      retries.shutdownNow();
    }
    if (session != null) {
      session.close();
    }
  }
}
