package tripstream.flink;

import static org.assertj.core.api.Assertions.assertThat;

import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.sync.RedisCommands;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import tripstream.tables.ServingStores;

/** The compare-and-set script that keeps each zone's newest window in Redis. */
@Tag("integration")
class RedisLatestIT {
  private static final Duration TTL = Duration.ofMinutes(15);
  private static RedisCommands<String, String> redis;

  @BeforeAll
  static void start() throws Exception {
    TestStack.start();
    redis = TestStack.redis();
  }

  @BeforeEach
  void clear() {
    redis.flushall();
  }

  private static long write(ZoneMetrics.Row row, long version) {
    return redis.eval(
        ServingStores.REDIS_SCRIPT,
        ScriptOutputType.INTEGER,
        new String[] {ServingStores.redisKey(row.zoneId())},
        ServingStores.redisArgs(Rows.metricValues(row), version, TTL));
  }

  private static ZoneMetrics.Row row(String windowStart, long requests, Long meanFare) {
    Instant ws = Instant.parse(windowStart);
    return new ZoneMetrics.Row(
        7, ws, ws.plus(ZoneWindows.SIZE), requests, 0, null, null, 1, 1.0, 10, meanFare, 0L);
  }

  private static String requests() {
    return redis.hget(ServingStores.redisKey(7), "requests");
  }

  @Test
  void aNewerWindowReplacesAndAnOlderOneDoesNot() {
    assertThat(write(row("2025-01-15T13:05:00Z", 1, 10L), 1)).isEqualTo(1);
    assertThat(write(row("2025-01-15T13:00:00Z", 2, 10L), 2)).isZero();
    assertThat(requests()).isEqualTo("1");
    assertThat(write(row("2025-01-15T13:10:00Z", 3, 10L), 3)).isEqualTo(1);
    assertThat(requests()).isEqualTo("3");
  }

  @Test
  void withinOneWindowTheHigherVersionWinsWhateverTheArrivalOrder() {
    assertThat(write(row("2025-01-15T13:05:00Z", 2, 10L), 20)).isEqualTo(1);
    assertThat(write(row("2025-01-15T13:05:00Z", 1, 10L), 10)).isZero();
    assertThat(write(row("2025-01-15T13:05:00Z", 2, 10L), 20)).isZero();
    assertThat(requests()).isEqualTo("2");
  }

  @Test
  void aReplacementDropsMetricsThatBecameNullAndSetsTheTtl() {
    write(row("2025-01-15T13:05:00Z", 1, 10L), 1);
    write(row("2025-01-15T13:10:00Z", 1, null), 2);
    assertThat(redis.hexists(ServingStores.redisKey(7), "mean_fare_cents")).isFalse();
    assertThat(redis.hget(ServingStores.redisKey(7), "window_start"))
        .isEqualTo(Long.toString(Instant.parse("2025-01-15T13:10:00Z").toEpochMilli()));
    assertThat(redis.pttl(ServingStores.redisKey(7)))
        .isBetween(TTL.toMillis() - 5_000, TTL.toMillis());
  }
}
