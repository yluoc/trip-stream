package tripstream.spark;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/** The cases of producer/internal/tlc/trip_test.go, against the Java port. */
class TlcTest {
  private static LocalDateTime wall(String s) {
    return LocalDateTime.parse(s.replace(' ', 'T'));
  }

  @Test
  void localToUtcMatchesTheGoReader() {
    String[][] cases = {
      {"2025-01-15 08:00:00", "2025-01-15T13:00:00Z"},
      {"2025-07-01 12:00:00", "2025-07-01T16:00:00Z"},
      {"2025-03-09 01:59:59", "2025-03-09T06:59:59Z"},
      {"2025-03-09 02:30:00", "2025-03-09T07:30:00Z"}, // gap: shifted forward
      {"2025-03-09 03:00:00", "2025-03-09T07:00:00Z"},
      {"2025-11-02 01:30:00", "2025-11-02T05:30:00Z"}, // overlap: the earlier instant
      {"2025-11-02 02:00:00", "2025-11-02T07:00:00Z"},
      {"2025-11-02 00:59:59", "2025-11-02T04:59:59Z"},
    };
    for (String[] c : cases) {
      assertThat(Tlc.localToUtc(wall(c[0]))).as(c[0]).isEqualTo(Instant.parse(c[1]));
    }
    assertThat(Tlc.localToUtc(wall("2025-01-15 08:00:00").plusNanos(250_000_000)).getNano())
        .isEqualTo(250_000_000);
  }

  @Test
  void conversionsRoundHalfAwayFromZero() {
    assertThat(Tlc.dollarsToCents(18.21)).isEqualTo(1821);
    assertThat(Tlc.dollarsToCents(0.29 + 0.01)).isEqualTo(30);
    assertThat(Tlc.dollarsToCents(-0.99)).isEqualTo(-99);
    assertThat(Tlc.roundHalfAwayFromZero(2.5)).isEqualTo(3);
    assertThat(Tlc.roundHalfAwayFromZero(-2.5)).isEqualTo(-3);
    assertThat(Tlc.roundHalfAwayFromZero(0.49999999999999994)).isZero();
    assertThat(Tlc.roundHalfAwayFromZero(1 * Tlc.METRES_PER_MILE)).isEqualTo(1609);
    assertThat(Tlc.roundHalfAwayFromZero(2.88 * Tlc.METRES_PER_MILE)).isEqualTo(4635);
    assertThat(Tlc.roundHalfAwayFromZero(0.0003 * Tlc.METRES_PER_MILE)).isZero();
    assertThat(Tlc.tripId("ba48c8455acb" + "0".repeat(52), 288))
        .isEqualTo("ba48c8455acb-000000288");
  }

  private static Tlc.Raw good() {
    return new Tlc.Raw(
        Tlc.UBER_LICENSE,
        wall("2025-01-15 08:00:00"),
        wall("2025-01-15 08:03:00"),
        wall("2025-01-15 08:04:00"),
        wall("2025-01-15 08:20:00"),
        161,
        237,
        2.0,
        960L,
        18.21,
        0.0,
        null,
        null,
        null,
        null,
        3.0,
        15.71,
        null,
        "N");
  }

  @Test
  void keepsAGoodRow() {
    Tlc.Trip t = Tlc.clean(good(), "x-000000001");
    assertThat(t).isNotNull();
    assertThat(t.request()).isEqualTo(Instant.parse("2025-01-15T13:00:00Z"));
    assertThat(t.onScene()).isEqualTo(Instant.parse("2025-01-15T13:03:00Z"));
    assertThat(t.distanceM()).isEqualTo(3219);
    assertThat(t.tripTimeS()).isEqualTo(960);
    assertThat(t.baseFareCents()).isEqualTo(1821);
    assertThat(t.tipsCents()).isEqualTo(300);
    assertThat(t.driverPayCents()).isEqualTo(1571);
    assertThat(t.sharedRequest()).isFalse();
    assertThat(Tlc.clean(with(set(18, "Y")), "x").sharedRequest()).isTrue();
    assertThat(Tlc.clean(with(set(18, " ")), "x").sharedRequest()).isNull();
    assertThat(Tlc.events(t))
        .extracting(r -> r.getString(2))
        .containsExactly("TripRequested", "DriverArrived", "TripStarted", "TripCompleted");
  }

  private static Tlc.Raw with(UnaryOperator<Object[]> f) {
    Tlc.Raw g = good();
    Object[] v = {
      g.license(), g.request(), g.onScene(), g.pickup(), g.dropoff(), g.puLocationId(),
      g.doLocationId(), g.tripMiles(), g.tripTime(), g.baseFare(), g.tolls(), g.bcf(),
      g.salesTax(), g.congestion(), g.airportFee(), g.tips(), g.driverPay(), g.cbdCongestion(),
      g.sharedRequestFlag()
    };
    v = f.apply(v);
    return new Tlc.Raw(
        (String) v[0],
        (LocalDateTime) v[1],
        (LocalDateTime) v[2],
        (LocalDateTime) v[3],
        (LocalDateTime) v[4],
        (Integer) v[5],
        (Integer) v[6],
        (Double) v[7],
        (Long) v[8],
        (Double) v[9],
        (Double) v[10],
        (Double) v[11],
        (Double) v[12],
        (Double) v[13],
        (Double) v[14],
        (Double) v[15],
        (Double) v[16],
        (Double) v[17],
        (String) v[18]);
  }

  private static UnaryOperator<Object[]> set(int i, Object value) {
    return v -> {
      v[i] = value;
      return v;
    };
  }

  @Test
  void dropsWhatTheGoReaderDrops() {
    Object[][] cases = {
      {"lyft", set(0, "HV0005")},
      {"null license", set(0, null)},
      {"null pickup", set(3, null)},
      {"null fare", set(9, null)},
      {"zone 0", set(5, 0)},
      {"zone 266", set(6, 266)},
      {"zero miles", set(7, 0.0)},
      {"negative miles", set(7, -1.0)},
      {"zero time", set(8, 0L)},
      {"dropoff before pickup", set(4, wall("2025-01-15 08:03:59"))},
      {"pickup before request", set(3, wall("2025-01-15 07:59:59"))},
      {"too long", set(4, wall("2025-01-15 12:00:01"))},
      {"too fast", (UnaryOperator<Object[]>) v -> set(8, 1200L).apply(set(7, 30.0).apply(v))},
      {"fare below $1", set(9, 0.99)},
      {"negative fare", set(9, -5.0)},
      {"fare above $500", set(9, 500.01)},
    };
    for (Object[] c : cases) {
      @SuppressWarnings("unchecked")
      UnaryOperator<Object[]> mut = (UnaryOperator<Object[]>) c[1];
      assertThat(Tlc.clean(with(mut), "x")).as((String) c[0]).isNull();
    }
  }

  @Test
  void onSceneOutsideTheSpanGivesNoArrival() {
    Tlc.Trip t = Tlc.clean(with(set(2, wall("2025-01-15 08:05:00"))), "x");
    assertThat(t.onScene()).isNull();
    assertThat(Tlc.events(t)).hasSize(3);
  }
}
