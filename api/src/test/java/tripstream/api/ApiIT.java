package tripstream.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;

/** REST and GraphQL against Postgres, Cassandra and Redis holding what the sinks write. */
@Tag("integration")
@AutoConfigureObservability
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ApiIT {
  static final GenericContainer<?> REDIS = ApiStack.redis();

  @Autowired TestRestTemplate http;
  @Autowired JdbcClient jdbc;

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

  private JsonNode get(String path) {
    ResponseEntity<JsonNode> r = http.getForEntity(path, JsonNode.class);
    assertThat(r.getStatusCode()).as(path + " " + r.getBody()).isEqualTo(HttpStatus.OK);
    return r.getBody();
  }

  private static List<Integer> ids(JsonNode items, String path) {
    return StreamSupport.stream(items.spliterator(), false).map(n -> n.at(path).asInt()).toList();
  }

  @Test
  void zonesPageWithCursorsAndPlaceholdersFollowTheRule() throws Exception {
    // Loading again changes nothing.
    ApiStack.loadZones();
    assertThat(jdbc.sql("SELECT count(*) FROM zones").query(Long.class).single()).isEqualTo(7);

    JsonNode first = get("/v1/zones?limit=4");
    assertThat(ids(first.get("items"), "/id")).containsExactly(1, 2, 3, 132);
    JsonNode second = get("/v1/zones?limit=4&cursor=" + first.get("nextCursor").asText());
    assertThat(ids(second.get("items"), "/id")).containsExactly(161, 264, 265);
    assertThat(second.get("nextCursor").isNull()).isTrue();

    JsonNode unknown = get("/v1/zones/264");
    assertThat(unknown.get("placeholder").asBoolean()).isTrue();
    assertThat(unknown.get("borough").isNull()).isTrue();
    assertThat(unknown.get("name").isNull()).isTrue();
    JsonNode outside = get("/v1/zones/265");
    assertThat(outside.get("placeholder").asBoolean()).isTrue();
    assertThat(outside.get("name").asText()).isEqualTo("Outside of NYC");
    assertThat(get("/v1/zones/161").get("placeholder").asBoolean()).isFalse();
  }

  @Test
  void liveComesFromRedisAndFallsBackToCassandraWhenTheKeyIsMissing() {
    ResponseEntity<JsonNode> fresh = http.getForEntity("/v1/zones/161/live", JsonNode.class);
    assertThat(fresh.getHeaders().getFirst(RestApi.SOURCE_HEADER)).isEqualTo("redis");
    assertThat(fresh.getBody().get("fresh").asBoolean()).isTrue();
    assertThat(fresh.getBody().at("/point/windowStart").asText()).isEqualTo("2025-01-15T09:00:00Z");
    assertThat(fresh.getBody().at("/point/requests").asLong()).isEqualTo(22);

    ResponseEntity<JsonNode> stale = http.getForEntity("/v1/zones/132/live", JsonNode.class);
    assertThat(stale.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(stale.getHeaders().getFirst(RestApi.SOURCE_HEADER)).isEqualTo("cassandra-fallback");
    assertThat(stale.getBody().get("fresh").asBoolean()).isFalse();
    assertThat(stale.getBody().get("source").asText()).isEqualTo("CASSANDRA");
    assertThat(stale.getBody().get("fallbackReason").asText()).isEqualTo("NOT_IN_REDIS");
    assertThat(stale.getBody().at("/point/windowStart").asText()).isEqualTo("2025-01-15T09:00:00Z");

    ResponseEntity<JsonNode> none = http.getForEntity("/v1/zones/3/live", JsonNode.class);
    assertThat(none.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(none.getBody().get("type").asText()).isEqualTo("/problems/no-live-data");
  }

  @Test
  void fiveMinuteSeriesPagesAndHoursAggregate() {
    String range = "from=2025-01-15T08:00:00Z&to=2025-01-15T09:05:00Z";
    JsonNode p1 = get("/v1/zones/161/metrics?" + range + "&limit=5");
    assertThat(p1.get("items")).hasSize(5);
    JsonNode p2 =
        get("/v1/zones/161/metrics?" + range + "&limit=5&cursor=" + p1.get("nextCursor").asText());
    JsonNode p3 =
        get("/v1/zones/161/metrics?" + range + "&limit=5&cursor=" + p2.get("nextCursor").asText());
    assertThat(p3.get("items")).hasSize(3);
    assertThat(p3.get("nextCursor").isNull()).isTrue();
    assertThat(p3.at("/items/2/windowStart").asText()).isEqualTo("2025-01-15T09:00:00Z");

    JsonNode hours =
        get(
            "/v1/zones/161/metrics?from=2025-01-15T08:00:00Z&to=2025-01-15T10:00:00Z&granularity=1h");
    assertThat(hours.get("items")).hasSize(2);
    JsonNode eight = hours.at("/items/0");
    assertThat(eight.get("windowStart").asText()).isEqualTo("2025-01-15T08:00:00Z");
    // requests 10..21 over 12 windows, 5 completions each.
    assertThat(eight.get("requests").asLong()).isEqualTo(186);
    assertThat(eight.get("completions").asLong()).isEqualTo(60);
    assertThat(eight.get("demandSupplyProxyRatio").asDouble()).isEqualTo(3.1);
    assertThat(eight.get("waitP50S").isNull()).isTrue();

    // A range across midnight reads both day partitions, in time order.
    JsonNode midnight =
        get("/v1/zones/2/metrics?from=2025-01-14T23:00:00Z&to=2025-01-15T01:00:00Z");
    assertThat(midnight.at("/items/0/windowStart").asText()).isEqualTo("2025-01-14T23:55:00Z");
    assertThat(midnight.at("/items/1/windowStart").asText()).isEqualTo("2025-01-15T00:00:00Z");
  }

  @Test
  void rankingLeavesPlaceholdersOut() {
    JsonNode top = get("/v1/windows/2025-01-15T08:00:00Z/top?metric=requests&limit=10");
    assertThat(ids(top.get("items"), "/zone/id")).containsExactly(132, 161, 1);
    assertThat(top.at("/items/0/zone/name").asText()).isEqualTo("JFK Airport");
    assertThat(top.at("/items/0/value").asDouble()).isEqualTo(20.0);
  }

  @Test
  void graphQlServesZonesWithLiveAndSeries() {
    String q =
        "{ zone(id: 161) { name live { source fresh point { requests } }"
            + " series(from: \"2025-01-15T08:00:00Z\", to: \"2025-01-15T10:00:00Z\","
            + " granularity: HOUR) { windowStart requests waitP50S } } }";
    JsonNode r = http.postForObject("/graphql", Map.of("query", q), JsonNode.class);
    assertThat(r.get("errors")).as(r.toString()).isNull();
    JsonNode z = r.at("/data/zone");
    assertThat(z.get("name").asText()).isEqualTo("Midtown Center");
    assertThat(z.at("/live/source").asText()).isEqualTo("REDIS");
    assertThat(z.at("/live/point/requests").asLong()).isEqualTo(22);
    assertThat(z.at("/series/0/requests").asLong()).isEqualTo(186);
    assertThat(z.at("/series/0/waitP50S").isNull()).isTrue();
  }

  @Test
  void readinessAndMetrics() {
    assertThat(get("/actuator/health/readiness").get("status").asText()).isEqualTo("UP");
    get("/v1/zones/161");
    String prom = http.getForObject("/actuator/prometheus", String.class);
    assertThat(prom)
        .contains("http_server_requests_seconds_bucket{")
        .contains("tripstream_live_lookups_total{")
        .contains("tripstream_dependency_seconds_bucket{");
  }
}
