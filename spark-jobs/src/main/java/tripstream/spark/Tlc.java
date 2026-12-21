package tripstream.spark;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;

/**
 * The TLC cleaning and event derivation of producer/internal/tlc and producer/internal/events,
 * which are the spec: same rules in the same order, same rounding, same ids. The golden-file test
 * holds the two together.
 */
final class Tlc {
  static final String UBER_LICENSE = "HV0003";
  static final Duration MAX_TRIP_SPAN = Duration.ofHours(4);
  static final double MAX_MPH = 80.0;
  static final long MIN_FARE_CENTS = 100;
  static final long MAX_FARE_CENTS = 50_000;
  static final int MAX_ZONE_ID = 265;
  static final double METRES_PER_MILE = 1609.344;
  static final ZoneId NEW_YORK = ZoneId.of("America/New_York");

  /** The Parquet columns read, nullable as in the files. */
  record Raw(
      String license,
      LocalDateTime request,
      LocalDateTime onScene,
      LocalDateTime pickup,
      LocalDateTime dropoff,
      Integer puLocationId,
      Integer doLocationId,
      Double tripMiles,
      Long tripTime,
      Double baseFare,
      Double tolls,
      Double bcf,
      Double salesTax,
      Double congestion,
      Double airportFee,
      Double tips,
      Double driverPay,
      Double cbdCongestion,
      String sharedRequestFlag) {}

  /** A kept trip; onScene is null when unknown or outside [request, pickup]. */
  record Trip(
      String id,
      Instant request,
      Instant onScene,
      Instant pickup,
      Instant dropoff,
      int pickupZone,
      int dropoffZone,
      int distanceM,
      int tripTimeS,
      long baseFareCents,
      long tollsCents,
      long congestionSurchargeCents,
      long airportFeeCents,
      long tipsCents,
      long driverPayCents,
      long cbdCongestionFeeCents,
      Boolean sharedRequest) {}

  private Tlc() {}

  /** The first 12 hex digits of the file's SHA-256 and the row's 0-based index in the file. */
  static String tripId(String fileSha256, long rowIndex) {
    return String.format("%s-%09d", fileSha256.substring(0, 12), rowIndex);
  }

  /** The cleaned trip, or null if a rule drops the row (rules in the Go reader's order). */
  static Trip clean(Raw r, String id) {
    if (!UBER_LICENSE.equals(r.license())) {
      return null;
    }
    if (r.request() == null
        || r.pickup() == null
        || r.dropoff() == null
        || r.puLocationId() == null
        || r.doLocationId() == null
        || r.tripMiles() == null
        || r.tripTime() == null
        || r.baseFare() == null) {
      return null;
    }
    if (!validZone(r.puLocationId()) || !validZone(r.doLocationId())) {
      return null;
    }
    if (r.tripMiles() <= 0 || r.tripTime() <= 0) {
      return null;
    }
    Instant request = localToUtc(r.request());
    Instant pickup = localToUtc(r.pickup());
    Instant dropoff = localToUtc(r.dropoff());
    long baseFare = dollarsToCents(r.baseFare());
    if (dropoff.isBefore(pickup) || pickup.isBefore(request)) {
      return null;
    }
    if (Duration.between(request, dropoff).compareTo(MAX_TRIP_SPAN) > 0) {
      return null;
    }
    if (r.tripMiles() / (r.tripTime() / 3600.0) > MAX_MPH) {
      return null;
    }
    if (baseFare < MIN_FARE_CENTS || baseFare > MAX_FARE_CENTS) {
      return null;
    }
    Instant onScene = null;
    if (r.onScene() != null) {
      Instant on = localToUtc(r.onScene());
      if (!on.isBefore(request) && !on.isAfter(pickup)) {
        onScene = on;
      }
    }
    return new Trip(
        id,
        request,
        onScene,
        pickup,
        dropoff,
        r.puLocationId(),
        r.doLocationId(),
        (int) roundHalfAwayFromZero(r.tripMiles() * METRES_PER_MILE),
        // Go's int32 conversion, which wraps like Java's narrowing cast.
        (int) (long) r.tripTime(),
        baseFare,
        centsOrZero(r.tolls()),
        centsOrZero(r.congestion()),
        centsOrZero(r.airportFee()),
        centsOrZero(r.tips()),
        centsOrZero(r.driverPay()),
        centsOrZero(r.cbdCongestion()),
        yesNo(r.sharedRequestFlag()));
  }

  /** Y or N; anything else, including null, is unknown (as tlc.yesNo). */
  static Boolean yesNo(String flag) {
    return "Y".equals(flag) ? Boolean.TRUE : "N".equals(flag) ? Boolean.FALSE : null;
  }

  /**
   * The trip's events as rows of {@code Tables.EVENT_SCHEMA}, in within-trip order. Times are
   * truncated to milliseconds, the event schema's precision.
   */
  static List<Row> events(Trip t) {
    List<Row> out = new ArrayList<>(4);
    out.add(event(t, "req", "TripRequested", t.request(), t.pickupZone(), null, null));
    if (t.onScene() != null) {
      out.add(event(t, "arr", "DriverArrived", t.onScene(), t.pickupZone(), null, null));
    }
    out.add(event(t, "pu", "TripStarted", t.pickup(), t.pickupZone(), ms(t.request()), null));
    out.add(event(t, "do", "TripCompleted", t.dropoff(), t.dropoffZone(), null, t));
    return out;
  }

  private static Row event(
      Trip t, String code, String type, Instant at, int zone, Instant requestTime, Trip done) {
    return RowFactory.create(
        t.id() + "/" + code,
        t.id(),
        type,
        ms(at),
        zone,
        requestTime,
        done == null ? null : done.pickupZone(),
        done == null ? null : done.distanceM(),
        done == null ? null : done.tripTimeS(),
        done == null ? null : done.baseFareCents(),
        done == null ? null : done.tollsCents(),
        done == null ? null : done.congestionSurchargeCents(),
        done == null ? null : done.cbdCongestionFeeCents(),
        done == null ? null : done.airportFeeCents(),
        done == null ? null : done.tipsCents(),
        done == null ? null : done.driverPayCents(),
        done == null ? null : done.sharedRequest());
  }

  /**
   * TLC wall times are naive America/New_York. ofLocal with no preferred offset takes the earlier
   * instant in a fall-back overlap and moves a spring-forward gap time later by the gap, which is
   * what tlc.LocalToUTC was written to match.
   */
  static Instant localToUtc(LocalDateTime wall) {
    return ZonedDateTime.ofLocal(wall, NEW_YORK, null).toInstant();
  }

  /** Go's math.Round: half away from zero, exact on the double's value. */
  static long roundHalfAwayFromZero(double x) {
    double a = Math.abs(x);
    double t = Math.floor(a);
    if (a - t >= 0.5) {
      t += 1;
    }
    return (long) Math.copySign(t, x);
  }

  static long dollarsToCents(double d) {
    return roundHalfAwayFromZero(d * 100);
  }

  private static long centsOrZero(Double d) {
    return d == null ? 0 : dollarsToCents(d);
  }

  private static boolean validZone(int z) {
    return z >= 1 && z <= MAX_ZONE_ID;
  }

  private static Instant ms(Instant t) {
    return t.truncatedTo(ChronoUnit.MILLIS);
  }
}
