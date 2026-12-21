package tripstream.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.graphql.GraphQlTest;
import org.springframework.context.annotation.Import;
import org.springframework.graphql.execution.ErrorType;
import org.springframework.graphql.test.tester.GraphQlTester;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/** Validation, limits and error shapes of /graphql, with the services mocked. */
@GraphQlTest(GraphQlApi.class)
@Import({GraphQlConfig.class, RankingService.class})
class GraphQlApiTest {
  @Autowired GraphQlTester graphQl;
  @MockitoBean ZoneDirectory zones;
  @MockitoBean LiveService live;
  @MockitoBean SeriesService series;
  @MockitoBean CassandraStore cassandra;

  @Test
  void badDateTimeIsAValidationError() {
    graphQl
        .document("{ topZones(window: \"yesterday\", metric: REQUESTS) { rank } }")
        .execute()
        .errors()
        .satisfy(
            errors -> {
              assertThat(errors).hasSize(1);
              assertThat(errors.get(0).getMessage()).contains("DateTime must be ISO-8601");
            });
  }

  @Test
  void apiErrorsCarryTheirClassAndProblem() {
    graphQl
        .document(
            "{ topZones(window: \"2025-01-15T08:05:00Z\", metric: REQUESTS, limit: 500) { rank } }")
        .execute()
        .errors()
        .satisfy(
            errors -> {
              assertThat(errors).hasSize(1);
              assertThat(errors.get(0).getErrorType()).isEqualTo(ErrorType.BAD_REQUEST);
              assertThat(errors.get(0).getExtensions()).containsEntry("problem", "invalid-limit");
            });
  }

  @Test
  void unknownZoneIsNull() {
    when(zones.get(anyInt())).thenReturn(Optional.empty());
    graphQl.document("{ zone(id: 999) { id } }").execute().path("zone").valueIsNull();
  }

  @Test
  void tooDeepIsRejected() {
    String q = "{ __type(name: \"Zone\") { fields { type { name } } } }";
    for (int i = 0; i < 14; i++) {
      q = q.replace("{ name }", "{ ofType { name } }");
    }
    graphQl
        .document(q)
        .execute()
        .errors()
        .satisfy(
            errors -> {
              assertThat(errors).hasSize(1);
              assertThat(errors.get(0).getMessage()).containsIgnoringCase("depth");
            });
  }

  @Test
  void tooComplexIsRejected() {
    when(cassandra.window(any())).thenReturn(List.of());
    StringBuilder q = new StringBuilder("{ zones(first: 300) { nodes { id");
    for (int i = 0; i < 10; i++) {
      q.append(" s")
          .append(i)
          .append(
              ": series(from: \"2025-01-15T00:00:00Z\", to: \"2025-01-15T01:00:00Z\") { requests }");
    }
    q.append(" } } }");
    graphQl
        .document(q.toString())
        .execute()
        .errors()
        .satisfy(
            errors -> {
              assertThat(errors).hasSize(1);
              assertThat(errors.get(0).getMessage()).containsIgnoringCase("complexity");
            });
  }
}
