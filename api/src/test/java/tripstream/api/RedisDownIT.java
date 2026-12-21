package tripstream.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;

/**
 * Redis hangs (container paused): live answers from Cassandra within the Redis timeout, marked as a
 * fallback, and the API stays ready. Then Redis is back and live is fresh again.
 */
@Tag("integration")
@AutoConfigureObservability
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RedisDownIT {
  static final GenericContainer<?> REDIS = ApiStack.redis();

  @Autowired TestRestTemplate http;

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) {
    ApiStack.properties(r, REDIS::getHost, () -> REDIS.getMappedPort(6379));
  }

  @BeforeAll
  static void seed() throws Exception {
    ApiStack.start();
    REDIS.start();
    ApiStack.seed();
    ApiStack.seedRedis("redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379));
  }

  @Test
  void liveFallsBackWhileRedisIsDown() {
    assertThat(source(http.getForEntity("/v1/zones/161/live", JsonNode.class))).isEqualTo("redis");

    var docker = REDIS.getDockerClient();
    docker.pauseContainerCmd(REDIS.getContainerId()).exec();
    try {
      Instant start = Instant.now();
      ResponseEntity<JsonNode> r = http.getForEntity("/v1/zones/161/live", JsonNode.class);
      Duration took = Duration.between(start, Instant.now());
      assertThat(r.getStatusCode().value()).isEqualTo(200);
      assertThat(source(r)).isEqualTo("cassandra-fallback");
      assertThat(r.getBody().get("fresh").asBoolean()).isFalse();
      assertThat(r.getBody().get("fallbackReason").asText()).isEqualTo("REDIS_UNAVAILABLE");
      // Cassandra's newest window for the zone, not Redis's.
      assertThat(r.getBody().at("/point/windowStart").asText()).isEqualTo("2025-01-15T09:00:00Z");
      assertThat(r.getBody().at("/point/requests").asLong()).isEqualTo(22);
      assertThat(took).isLessThan(Duration.ofSeconds(1));

      JsonNode ready = http.getForObject("/actuator/health/readiness", JsonNode.class);
      assertThat(ready.get("status").asText()).isEqualTo("UP");
      JsonNode health = http.getForObject("/actuator/health", JsonNode.class);
      assertThat(health.at("/components/redis/status").asText()).isEqualTo("DOWN");

      String prom = http.getForObject("/actuator/prometheus", String.class);
      assertThat(prom)
          .containsPattern(
              "tripstream_live_lookups_total\\{[^}]*fallback_reason=\"redis_unavailable\"[^}]*\\} 1\\.0");
    } finally {
      docker.unpauseContainerCmd(REDIS.getContainerId()).exec();
    }
    assertThat(source(http.getForEntity("/v1/zones/161/live", JsonNode.class))).isEqualTo("redis");
  }

  private static String source(ResponseEntity<JsonNode> r) {
    return r.getHeaders().getFirst(RestApi.SOURCE_HEADER);
  }
}
