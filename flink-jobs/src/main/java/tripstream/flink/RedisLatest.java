package tripstream.flink;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.TimeoutOptions;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.ThreadSafeSimpleCounter;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;

/**
 * Keeps each zone's newest window in a Redis hash, {@code zone:<id>:latest}. Fields are the metric
 * columns (timestamps as epoch milliseconds, null metrics absent) plus {@code version}.
 */
final class RedisLatest extends RichAsyncFunction<ZoneMetrics.Row, Void> {
  /**
   * Replaces the hash only if the incoming row is for a newer window, or for the same window with a
   * higher version (a later firing). So a re-fired older window, or a retry that lands after a
   * newer write, cannot overwrite what is there. Every accepted write resets the TTL.
   */
  static final String SCRIPT =
      """
      local cur = redis.call('HMGET', KEYS[1], 'window_start', 'version')
      local ws, v = tonumber(ARGV[1]), tonumber(ARGV[2])
      if cur[1] then
        local cws, cv = tonumber(cur[1]), tonumber(cur[2])
        if cws > ws or (cws == ws and cv >= v) then return 0 end
      end
      redis.call('DEL', KEYS[1])
      redis.call('HSET', KEYS[1], 'version', ARGV[2], unpack(ARGV, 4))
      redis.call('PEXPIRE', KEYS[1], ARGV[3])
      return 1
      """;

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

  static String key(int zone) {
    return "zone:" + zone + ":latest";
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
    String[] keys = {key(row.zoneId())};
    String[] args = args(row, versions.next(), ttl);
    RetryForever.run(
        "redis write zone " + row.zoneId() + " window " + row.windowStart(),
        () -> redis.<Long>eval(SCRIPT, ScriptOutputType.INTEGER, keys, args),
        retries,
        retried,
        () -> out.complete(Collections.emptyList()));
  }

  /** window_start, version, ttl, then field/value pairs. */
  static String[] args(ZoneMetrics.Row row, long version, Duration ttl) {
    List<String> a = new ArrayList<>();
    a.add(Long.toString(row.windowStart().toEpochMilli()));
    a.add(Long.toString(version));
    a.add(Long.toString(ttl.toMillis()));
    List<String> cols = Rows.metricColumns();
    Object[] values = Rows.metricValues(row);
    for (int i = 0; i < values.length; i++) {
      Object v = values[i];
      if (v != null) {
        a.add(cols.get(i));
        a.add(v instanceof Instant t ? Long.toString(t.toEpochMilli()) : v.toString());
      }
    }
    return a.toArray(String[]::new);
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
