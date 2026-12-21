package tripstream.flink;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.TimeoutOptions;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.ThreadSafeSimpleCounter;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import tripstream.tables.ServingStores;

/**
 * Keeps each zone's newest window in a Redis hash, {@code zone:<id>:latest}, through {@link
 * ServingStores#REDIS_SCRIPT}: only a newer window or a later firing of the same one replaces it.
 */
final class RedisLatest extends RichAsyncFunction<ZoneMetrics.Row, Void> {
  private final String uri;
  private final Duration ttl;

  private transient RedisClient client;
  private transient StatefulRedisConnection<String, String> conn;
  private transient RedisAsyncCommands<String, String> redis;
  private transient ScheduledExecutorService retries;
  private transient WriteVersions versions;
  private transient Counter retried;

  RedisLatest(String uri, Duration ttl) {
    this.uri = uri;
    this.ttl = ttl;
  }

  @Override
  public void open(OpenContext ctx) {
    client = RedisClient.create(uri);
    client.setOptions(
        ClientOptions.builder()
            // Fail commands at once while disconnected; RetryForever owns retrying.
            .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
            .timeoutOptions(TimeoutOptions.enabled(Duration.ofSeconds(5)))
            .build());
    conn = client.connect();
    redis = conn.async();
    retries = Executors.newSingleThreadScheduledExecutor();
    versions = new WriteVersions();
    retried =
        getRuntimeContext().getMetricGroup().counter("redisRetries", new ThreadSafeSimpleCounter());
  }

  @Override
  public void asyncInvoke(ZoneMetrics.Row row, ResultFuture<Void> out) {
    String[] keys = {ServingStores.redisKey(row.zoneId())};
    String[] args = ServingStores.redisArgs(Rows.metricValues(row), versions.next(), ttl);
    RetryForever.run(
        "redis write zone " + row.zoneId() + " window " + row.windowStart(),
        () -> redis.<Long>eval(ServingStores.REDIS_SCRIPT, ScriptOutputType.INTEGER, keys, args),
        retries,
        retried,
        () -> out.complete(Collections.emptyList()));
  }

  @Override
  public void close() {
    if (retries != null) {
      retries.shutdownNow();
    }
    if (conn != null) {
      conn.close();
    }
    if (client != null) {
      client.shutdown();
    }
  }
}
