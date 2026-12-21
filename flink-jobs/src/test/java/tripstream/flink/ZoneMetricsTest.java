package tripstream.flink;

import static org.assertj.core.api.Assertions.assertThat;
import static tripstream.flink.TestEvents.arrived;
import static tripstream.flink.TestEvents.completed;
import static tripstream.flink.TestEvents.requested;
import static tripstream.flink.TestEvents.started;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class ZoneMetricsTest {
  private static final Instant W = Instant.parse("2025-01-15T13:00:00Z");

  @Test
  void countsEachEventTypeOnce() {
    ZoneMetrics.Acc acc = ZoneMetrics.newAcc();
    ZoneMetrics.add(acc, requested("a", 1, "2025-01-15T13:00:10Z"));
    ZoneMetrics.add(acc, requested("b", 1, "2025-01-15T13:00:20Z"));
    ZoneMetrics.add(acc, requested("c", 1, "2025-01-15T13:00:30Z"));
    ZoneMetrics.add(acc, started("a", 1, "2025-01-15T13:04:10Z", "2025-01-15T13:00:10Z"));
    ZoneMetrics.add(acc, completed("x", 1, "2025-01-15T13:02:00Z", 1001));
    ZoneMetrics.add(acc, completed("y", 1, "2025-01-15T13:03:00Z", 1002));

    ZoneMetrics.Row r = ZoneMetrics.result(1, W, W.plusSeconds(300), acc);

    assertThat(r.requests()).isEqualTo(3);
    assertThat(r.pickups()).isEqualTo(1);
    assertThat(r.waitP50S()).isEqualTo(240);
    assertThat(r.waitP90S()).isEqualTo(240);
    assertThat(r.completions()).isEqualTo(2);
    assertThat(r.demandSupplyProxyRatio()).isEqualTo(1.5);
    assertThat(r.fareSumCents()).isEqualTo(2003);
    assertThat(r.meanFareCents()).isEqualTo(1002); // 1001.5 rounds half up
    assertThat(r.tipsSumCents()).isEqualTo(0);
  }

  @Test
  void tipsSumOverCompletionsAndStayUnknownForARestoredAccumulator() {
    ZoneMetrics.Acc fresh = ZoneMetrics.newAcc();
    ZoneMetrics.add(fresh, TestEvents.completed("x", 1, "2025-01-15T13:02:00Z", 1000, 150));
    ZoneMetrics.add(fresh, TestEvents.completed("y", 1, "2025-01-15T13:03:00Z", 1000, 50));
    assertThat(ZoneMetrics.result(1, W, W, fresh).tipsSumCents()).isEqualTo(200);

    // What restoring an accumulator saved before tips_sum_cents existed produces.
    ZoneMetrics.Acc restored = new ZoneMetrics.Acc();
    ZoneMetrics.add(restored, TestEvents.completed("z", 1, "2025-01-15T13:04:00Z", 1000, 70));
    assertThat(ZoneMetrics.result(1, W, W, restored).tipsSumCents()).isNull();
    assertThat(ZoneMetrics.merge(fresh, restored).tipsSumCents).isNull();
  }

  @Test
  void emptyRatiosAndPercentilesAreNull() {
    ZoneMetrics.Acc acc = ZoneMetrics.newAcc();
    ZoneMetrics.add(acc, requested("a", 1, "2025-01-15T13:00:10Z"));
    ZoneMetrics.Row r = ZoneMetrics.result(1, W, W.plusSeconds(300), acc);
    assertThat(r.waitP50S()).isNull();
    assertThat(r.waitP90S()).isNull();
    assertThat(r.demandSupplyProxyRatio()).isNull();
    assertThat(r.meanFareCents()).isNull();
  }

  @Test
  void driverArrivedChangesNothing() {
    assertThat(ZoneMetrics.contributes(arrived("a", 1, "2025-01-15T13:00:10Z"))).isFalse();
  }

  @Test
  void nearestRank() {
    int[] ten = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    assertThat(ZoneMetrics.nearestRank(ten, 50)).isEqualTo(5);
    assertThat(ZoneMetrics.nearestRank(ten, 90)).isEqualTo(9);
    int[] three = {10, 20, 30};
    assertThat(ZoneMetrics.nearestRank(three, 50)).isEqualTo(20);
    assertThat(ZoneMetrics.nearestRank(three, 90)).isEqualTo(30);
    assertThat(ZoneMetrics.nearestRank(new int[] {7}, 50)).isEqualTo(7);
  }

  @Test
  void mergeEqualsSequentialAdds() {
    ZoneMetrics.Acc a = ZoneMetrics.newAcc();
    ZoneMetrics.Acc b = ZoneMetrics.newAcc();
    ZoneMetrics.Acc all = ZoneMetrics.newAcc();
    for (int i = 0; i < 20; i++) {
      var e =
          started(
              "t" + i,
              1,
              "2025-01-15T13:0" + (i % 5) + ":00Z",
              "2025-01-15T12:5" + (i % 10) + ":00Z");
      ZoneMetrics.add(i % 2 == 0 ? a : b, e);
      ZoneMetrics.add(all, e);
    }
    assertThat(ZoneMetrics.result(1, W, W, ZoneMetrics.merge(a, b)))
        .isEqualTo(ZoneMetrics.result(1, W, W, all));
  }

  @Test
  void divideHalfUp() {
    assertThat(ZoneMetrics.divideHalfUp(5, 2)).isEqualTo(3);
    assertThat(ZoneMetrics.divideHalfUp(7, 3)).isEqualTo(2);
    assertThat(ZoneMetrics.divideHalfUp(8, 3)).isEqualTo(3);
  }
}
