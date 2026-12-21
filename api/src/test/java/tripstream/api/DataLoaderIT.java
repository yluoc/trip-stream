package tripstream.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;

/** topZones with nested live fields reads Redis once, counted at the wire. */
@Tag("integration")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DataLoaderIT {
  static final GenericContainer<?> REDIS = ApiStack.redis();
  static CountingProxy proxy;

  @Autowired TestRestTemplate http;

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) {
    ApiStack.properties(r, () -> "localhost", () -> proxy.port());
  }

  @BeforeAll
  static void seed() throws Exception {
    ApiStack.start();
    REDIS.start();
    proxy = new CountingProxy(REDIS.getHost(), REDIS.getMappedPort(6379));
    ApiStack.seed();
    ApiStack.seedRedis("redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379));
  }

  @AfterAll
  static void close() throws Exception {
    proxy.close();
  }

  private static final String QUERY =
      "{ topZones(window: \"2025-01-15T08:00:00Z\", metric: REQUESTS, limit: 3) {"
          + " rank zone { id name live { source point { windowStart } } } } }";

  @Test
  void rankingWithNestedLiveIsOneRedisRoundTrip() {
    // The first query opens the connection and loads the script (EVALSHA, then EVAL).
    run();
    proxy.reset();

    JsonNode r = run();
    assertThat(r.at("/data/topZones")).hasSize(3);
    assertThat(r.at("/data/topZones/1/zone/id").asInt()).isEqualTo(161);
    assertThat(r.at("/data/topZones/1/zone/live/source").asText()).isEqualTo("REDIS");
    // 132 and 1 have no Redis key and fall back to Cassandra, which is not Redis traffic.
    assertThat(r.at("/data/topZones/0/zone/live/source").asText()).isEqualTo("CASSANDRA");
    assertThat(proxy.sends()).isEqualTo(1);
  }

  private JsonNode run() {
    JsonNode r = http.postForObject("/graphql", Map.of("query", QUERY), JsonNode.class);
    assertThat(r.get("errors")).as(r.toString()).isNull();
    return r;
  }
}
