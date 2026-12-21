package tripstream.api;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

/** Validation and error shapes of the REST API, with the stores mocked. */
@WebMvcTest(RestApi.class)
@Import({SeriesService.class, RankingService.class})
class RestApiTest {
  @Autowired MockMvc mvc;
  @MockitoBean ZoneDirectory zones;
  @MockitoBean LiveService live;
  @MockitoBean CassandraStore cassandra;

  private static final Zone MIDTOWN =
      new Zone(161, "Manhattan", "Midtown Center", "Yellow Zone", false);

  @BeforeEach
  void zones() {
    when(zones.get(161)).thenReturn(Optional.of(MIDTOWN));
    when(zones.get(999)).thenReturn(Optional.empty());
  }

  @Test
  void unknownZoneIsAProblem() throws Exception {
    mvc.perform(get("/v1/zones/999"))
        .andExpect(status().isNotFound())
        .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
        .andExpect(jsonPath("$.type").value("/problems/unknown-zone"))
        .andExpect(jsonPath("$.title").value("unknown zone"))
        .andExpect(jsonPath("$.status").value(404))
        .andExpect(jsonPath("$.detail").value("There is no zone 999."));
  }

  @Test
  void rangeCapIsInTheProblem() throws Exception {
    mvc.perform(
            get("/v1/zones/161/metrics")
                .param("from", "2025-01-01T00:00:00Z")
                .param("to", "2025-01-09T00:00:00Z"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.type").value("/problems/range-too-large"))
        .andExpect(jsonPath("$.maxRange").value("PT168H"))
        .andExpect(jsonPath("$.granularity").value("5m"));
    // 1h allows 31 days.
    when(cassandra.range(any(Integer.class), any(), any())).thenReturn(List.of());
    mvc.perform(
            get("/v1/zones/161/metrics")
                .param("from", "2025-01-01T00:00:00Z")
                .param("to", "2025-01-09T00:00:00Z")
                .param("granularity", "1h"))
        .andExpect(status().isOk());
  }

  @Test
  void invalidParametersAreProblems() throws Exception {
    mvc.perform(get("/v1/zones/161/metrics").param("from", "yesterday").param("to", "now"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.type").value("/problems/invalid-parameter"));
    mvc.perform(get("/v1/zones/161/metrics").param("from", "2025-01-01T00:00:00Z"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.type").value("/problems/missing-parameter"));
    mvc.perform(
            get("/v1/zones/161/metrics")
                .param("from", "2025-01-02T00:00:00Z")
                .param("to", "2025-01-01T00:00:00Z"))
        .andExpect(jsonPath("$.type").value("/problems/invalid-range"));
    mvc.perform(
            get("/v1/zones/161/metrics")
                .param("from", "2025-01-01T00:00:00Z")
                .param("to", "2025-01-02T00:00:00Z")
                .param("granularity", "1d"))
        .andExpect(jsonPath("$.type").value("/problems/invalid-granularity"));
    mvc.perform(get("/v1/zones").param("limit", "0"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.type").value("/problems/invalid-parameter"))
        .andExpect(jsonPath("$.errors[0]").value("limit must be greater than or equal to 1"));
    mvc.perform(get("/v1/zones").param("cursor", "bm90LWEtY3Vyc29y"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.type").value("/problems/invalid-cursor"));
  }

  @Test
  void rankingNeedsAnAlignedWindowAndAKnownMetric() throws Exception {
    mvc.perform(get("/v1/windows/2025-01-15T08:03:00Z/top"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.type").value("/problems/invalid-window"));
    mvc.perform(get("/v1/windows/2025-01-15T08:05:00Z/top").param("metric", "tips"))
        .andExpect(jsonPath("$.type").value("/problems/invalid-metric"));
    mvc.perform(get("/v1/windows/2025-01-15T08:05:00Z/top").param("limit", "51"))
        .andExpect(jsonPath("$.type").value("/problems/invalid-limit"));
  }

  @Test
  void fallbackIsMarkedInBodyAndHeader() throws Exception {
    Instant ws = Instant.parse("2025-01-15T08:00:00Z");
    Point p = new Point(161, ws, ws.plusSeconds(300), 1, 1, 1, 1, 1, 1.0, 100, 100L, 0L);
    when(live.live(List.of(161)))
        .thenReturn(
            Map.of(
                161,
                new Live(
                    161, Live.Source.CASSANDRA, false, Live.FallbackReason.REDIS_UNAVAILABLE, p)));
    mvc.perform(get("/v1/zones/161/live"))
        .andExpect(status().isOk())
        .andExpect(header().string(RestApi.SOURCE_HEADER, "cassandra-fallback"))
        .andExpect(jsonPath("$.fresh").value(false))
        .andExpect(jsonPath("$.source").value("CASSANDRA"))
        .andExpect(jsonPath("$.fallbackReason").value("REDIS_UNAVAILABLE"))
        .andExpect(jsonPath("$.point.windowStart").value("2025-01-15T08:00:00Z"));
  }

  @Test
  void storeFailureIsServiceUnavailable() throws Exception {
    when(cassandra.window(any()))
        .thenThrow(new com.datastax.oss.driver.api.core.DriverTimeoutException("slow"));
    mvc.perform(get("/v1/windows/2025-01-15T08:05:00Z/top"))
        .andExpect(status().isServiceUnavailable())
        .andExpect(jsonPath("$.type").value("/problems/dependency-unavailable"));
  }
}
