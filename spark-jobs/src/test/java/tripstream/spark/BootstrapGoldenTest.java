package tripstream.spark;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;

/**
 * The Go reader is the spec: bootstrap on the fixture must reproduce
 * producer/internal/tlc/testdata/events.golden.jsonl byte for byte.
 */
class BootstrapGoldenTest {
  private static final Path TESTDATA = Path.of("../producer/internal/tlc/testdata");
  private static final DateTimeFormatter GOLDEN_TIME =
      DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
  private static final List<String> TYPE_ORDER =
      List.of("TripRequested", "DriverArrived", "TripStarted", "TripCompleted");

  @Test
  void reproducesTheGoldenFile() throws Exception {
    Path fixture = TESTDATA.resolve("fixture.parquet");
    List<Row> events =
        Bootstrap.events(LocalSpark.get(Map.of()), fixture.toString(), Bootstrap.sha256(fixture))
            .collectAsList();
    String got =
        events.stream()
            // The replay order (events.Less): event_time, trip_id, within-trip order.
            .sorted(
                Comparator.comparing((Row r) -> r.<Instant>getAs("event_time"))
                    .thenComparing(r -> r.<String>getAs("trip_id"))
                    .thenComparing(r -> TYPE_ORDER.indexOf(r.<String>getAs("event_type"))))
            .map(BootstrapGoldenTest::goldenJson)
            .collect(Collectors.joining("\n", "", "\n"));
    assertThat(got).isEqualTo(Files.readString(TESTDATA.resolve("events.golden.jsonl")));
  }

  /** events.GoldenJSON: sorted keys, fixed-width UTC times, payload fields flattened. */
  private static String goldenJson(Row r) {
    Map<String, Object> m = new TreeMap<>();
    m.put("event_id", r.getAs("event_id"));
    m.put("trip_id", r.getAs("trip_id"));
    m.put("type", r.getAs("event_type"));
    m.put("event_time", GOLDEN_TIME.format(r.<Instant>getAs("event_time")));
    m.put("zone_id", r.getAs("zone_id"));
    if (r.getAs("request_time") != null) {
      m.put("request_time", GOLDEN_TIME.format(r.<Instant>getAs("request_time")));
    }
    for (String f :
        List.of(
            "pickup_zone_id",
            "distance_m",
            "duration_s",
            "base_fare_cents",
            "tolls_cents",
            "congestion_surcharge_cents",
            "cbd_congestion_fee_cents",
            "airport_fee_cents",
            "tips_cents",
            "driver_pay_cents",
            "shared_request")) {
      if (r.getAs(f) != null) {
        m.put(f, r.getAs(f));
      }
    }
    return m.entrySet().stream()
        .map(
            e ->
                "\""
                    + e.getKey()
                    + "\":"
                    + (e.getValue() instanceof String s ? "\"" + s + "\"" : e.getValue()))
        .collect(Collectors.joining(",", "{", "}"));
  }
}
