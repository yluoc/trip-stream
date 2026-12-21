package tripstream.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class HourlyTest {
  private static Point window(String start, long requests, long completions, long fare, Long tips) {
    Instant s = Instant.parse(start);
    return new Point(
        7,
        s,
        s.plusSeconds(300),
        requests,
        requests,
        60,
        120,
        completions,
        completions == 0 ? null : (double) requests / completions,
        fare,
        completions == 0 ? null : fare / completions,
        tips);
  }

  @Test
  void sumsCountsAndRecomputesRatiosFromTheSums() {
    List<Point> hours =
        Hourly.of(
            List.of(
                window("2025-01-15T08:00:00Z", 4, 1, 1000, 100L),
                window("2025-01-15T08:55:00Z", 2, 2, 1001, 50L),
                window("2025-01-15T09:00:00Z", 3, 0, 0, 0L)));

    assertThat(hours).hasSize(2);
    Point eight = hours.get(0);
    assertThat(eight.windowStart()).isEqualTo(Instant.parse("2025-01-15T08:00:00Z"));
    assertThat(eight.windowEnd()).isEqualTo(Instant.parse("2025-01-15T09:00:00Z"));
    assertThat(eight.requests()).isEqualTo(6);
    assertThat(eight.completions()).isEqualTo(3);
    // From the sums (6/3), not the mean of the windows' ratios (4 and 1).
    assertThat(eight.demandSupplyProxyRatio()).isEqualTo(2.0);
    // 2001 / 3 = 667.0 exactly; the windows' means (1000, 500) would give 750.
    assertThat(eight.meanFareCents()).isEqualTo(667L);
    assertThat(eight.tipsSumCents()).isEqualTo(150L);
    assertThat(eight.waitP50S()).isNull();
    assertThat(eight.waitP90S()).isNull();

    Point nine = hours.get(1);
    assertThat(nine.demandSupplyProxyRatio()).isNull();
    assertThat(nine.meanFareCents()).isNull();
  }

  @Test
  void meanFareRoundsHalfUpAsTheStreamDoes() {
    Point h =
        Hourly.of(
                List.of(
                    window("2025-01-15T08:00:00Z", 1, 1, 1, 0L),
                    window("2025-01-15T08:05:00Z", 1, 1, 2, 0L)))
            .get(0);
    // 3 / 2 = 1.5 -> 2
    assertThat(h.meanFareCents()).isEqualTo(2L);
  }

  @Test
  void tipsAreNullIfAnyWindowMissedThem() {
    Point h =
        Hourly.of(
                List.of(
                    window("2025-01-15T08:00:00Z", 1, 1, 1, null),
                    window("2025-01-15T08:05:00Z", 1, 1, 2, 5L)))
            .get(0);
    assertThat(h.tipsSumCents()).isNull();
  }

  @Test
  void noWindowsNoHours() {
    assertThat(Hourly.of(List.of())).isEmpty();
  }
}
