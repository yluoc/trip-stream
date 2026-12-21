package tripstream.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import tripstream.events.DriverArrived;
import tripstream.events.TripCompleted;
import tripstream.events.TripEvent;
import tripstream.events.TripRequested;
import tripstream.events.TripStarted;

/** Hand-built events and the Go replayer's testdata, as Avro objects. */
final class TestEvents {
  static final Path TESTDATA = Path.of("../producer/internal/tlc/testdata");
  private static final ObjectMapper JSON = new ObjectMapper();

  private TestEvents() {}

  static TripEvent requested(String trip, int zone, String at) {
    return event(trip, "req", zone, at, new TripRequested());
  }

  static TripEvent arrived(String trip, int zone, String at) {
    return event(trip, "arr", zone, at, new DriverArrived());
  }

  static TripEvent started(String trip, int zone, String at, String requestedAt) {
    return event(trip, "pu", zone, at, new TripStarted(Instant.parse(requestedAt)));
  }

  static TripEvent completed(String trip, int zone, String at, long fareCents) {
    return completed(trip, zone, at, fareCents, 0);
  }

  static TripEvent completed(String trip, int zone, String at, long fareCents, long tipsCents) {
    return event(
        trip,
        "do",
        zone,
        at,
        new TripCompleted(1, 1000, 600, fareCents, 0L, 0L, 0L, 0L, tipsCents, 0L, null));
  }

  private static TripEvent event(String trip, String code, int zone, String at, Object payload) {
    return TripEvent.newBuilder()
        .setEventId(trip + "/" + code)
        .setTripId(trip)
        .setEventTime(Instant.parse(at))
        .setZoneId(zone)
        .setPayload(payload)
        .build();
  }

  /** Reads a golden JSONL file written by the Go replayer (events.GoldenJSON). */
  static List<TripEvent> readJsonl(String name) {
    try {
      return Files.readAllLines(TESTDATA.resolve(name)).stream().map(TestEvents::fromJson).toList();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static TripEvent fromJson(String line) {
    JsonNode n;
    try {
      n = JSON.readTree(line);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    Object payload =
        switch (n.get("type").asText()) {
          case "TripRequested" -> new TripRequested();
          case "DriverArrived" -> new DriverArrived();
          case "TripStarted" -> new TripStarted(Instant.parse(n.get("request_time").asText()));
          case "TripCompleted" ->
              new TripCompleted(
                  n.get("pickup_zone_id").asInt(),
                  n.get("distance_m").asInt(),
                  n.get("duration_s").asInt(),
                  n.get("base_fare_cents").asLong(),
                  n.get("tolls_cents").asLong(),
                  n.get("congestion_surcharge_cents").asLong(),
                  n.get("cbd_congestion_fee_cents").asLong(),
                  n.get("airport_fee_cents").asLong(),
                  n.get("tips_cents").asLong(),
                  n.get("driver_pay_cents").asLong(),
                  n.has("shared_request") ? n.get("shared_request").asBoolean() : null);
          default -> throw new IllegalArgumentException(line);
        };
    return TripEvent.newBuilder()
        .setEventId(n.get("event_id").asText())
        .setTripId(n.get("trip_id").asText())
        .setEventTime(Instant.parse(n.get("event_time").asText()))
        .setZoneId(n.get("zone_id").asInt())
        .setPayload(payload)
        .build();
  }
}
