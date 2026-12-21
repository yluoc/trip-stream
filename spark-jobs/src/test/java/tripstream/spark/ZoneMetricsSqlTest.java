package tripstream.spark;

import static org.assertj.core.api.Assertions.assertThat;
import static tripstream.spark.Fixtures.arrived;
import static tripstream.spark.Fixtures.completed;
import static tripstream.spark.Fixtures.requested;
import static tripstream.spark.Fixtures.started;
import static tripstream.spark.Fixtures.t;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;

/** The ZoneMetrics definitions (flink-jobs), worked by hand on tiny inputs. */
class ZoneMetricsSqlTest {
  private final SparkSession spark = LocalSpark.get(Map.of());

  private List<Row> fiveMinute(List<Row> events) {
    return ZoneMetricsSql.fiveMinute(spark, Fixtures.events(spark, events))
        .orderBy("zone_id", "window_start")
        .collectAsList();
  }

  @Test
  void aWindowsMetrics() {
    List<Row> rows =
        fiveMinute(
            List.of(
                requested("a", "12:00:00", 1),
                requested("a", "12:00:00", 1), // a duplicate copy counts once
                requested("b", "12:04:59", 1),
                started("c", "12:01:00", 1, "12:00:30"),
                started("d", "12:02:00", 1, "12:00:30"),
                started("e", "12:03:00", 1, "11:53:00"),
                completed("f", "12:01:00", 1, 1000, 100),
                completed("g", "12:02:00", 1, 1001, 50),
                arrived("h", "12:01:00", 2))); // opens no window
    assertThat(rows).hasSize(1);
    Row r = rows.get(0);
    assertThat(r.<Object>getAs("window_start")).isEqualTo(t("12:00:00"));
    assertThat(r.<Object>getAs("window_end")).isEqualTo(t("12:05:00"));
    assertThat(r.<Long>getAs("requests")).isEqualTo(2);
    assertThat(r.<Long>getAs("pickups")).isEqualTo(3);
    // Waits 30, 90, 600 s: nearest rank ceil(1.5) = 2 and ceil(2.7) = 3.
    assertThat(r.<Integer>getAs("wait_p50_s")).isEqualTo(90);
    assertThat(r.<Integer>getAs("wait_p90_s")).isEqualTo(600);
    assertThat(r.<Long>getAs("completions")).isEqualTo(2);
    assertThat(r.<Double>getAs("demand_supply_proxy_ratio")).isEqualTo(1.0);
    assertThat(r.<Long>getAs("fare_sum_cents")).isEqualTo(2001);
    assertThat(r.<Long>getAs("mean_fare_cents")).isEqualTo(1001); // 1000.5 rounds half up
    assertThat(r.<Long>getAs("tips_sum_cents")).isEqualTo(150);
  }

  @Test
  void windowBoundariesAndEmptyMetrics() {
    List<Row> rows =
        fiveMinute(List.of(requested("a", "12:04:59", 1), requested("b", "12:05:00", 1)));
    assertThat(rows)
        .extracting(r -> r.getAs("window_start"))
        .containsExactly(t("12:00:00"), t("12:05:00"));
    Row r = rows.get(0);
    assertThat(r.<Object>getAs("wait_p50_s")).isNull();
    assertThat(r.<Object>getAs("demand_supply_proxy_ratio")).isNull();
    assertThat(r.<Object>getAs("mean_fare_cents")).isNull();
    assertThat(r.<Long>getAs("fare_sum_cents")).isZero();
    assertThat(r.<Long>getAs("tips_sum_cents")).isZero();
  }

  @Test
  void nearestRankOverManyPickups() {
    // Distinct waits 1..70 s: request times step back one second each.
    List<Row> events = new ArrayList<>();
    for (int i = 1; i <= 70; i++) {
      events.add(
          started(
              "t" + i,
              "12:04:00",
              1,
              java.time.LocalTime.parse("12:04:00")
                  .minusSeconds(i)
                  .format(java.time.format.DateTimeFormatter.ISO_LOCAL_TIME)));
    }
    Row r = fiveMinute(events).get(0);
    assertThat(r.<Integer>getAs("wait_p90_s")).isEqualTo(63);
    assertThat(r.<Integer>getAs("wait_p50_s")).isEqualTo(35);
  }

  @Test
  void rollupsSumAndRecomputeRatios() {
    List<Row> five =
        ZoneMetricsSql.fiveMinute(
                spark,
                Fixtures.events(
                    spark,
                    List.of(
                        requested("a", "12:00:00", 1),
                        requested("b", "12:10:00", 1),
                        requested("c", "12:11:00", 1),
                        completed("d", "12:10:00", 1, 1000, 10),
                        completed("e", "12:59:59", 1, 2001, 20))))
            .collectAsList();
    Row hour =
        ZoneMetricsSql.rollup(
                spark,
                Fixtures.metrics(spark, five),
                "hour_start",
                "date_trunc('HOUR', window_start)")
            .collectAsList()
            .get(0);
    assertThat(hour.<Object>getAs("hour_start")).isEqualTo(t("12:00:00"));
    assertThat(hour.<Long>getAs("requests")).isEqualTo(3);
    assertThat(hour.<Long>getAs("completions")).isEqualTo(2);
    assertThat(hour.<Double>getAs("demand_supply_proxy_ratio")).isEqualTo(1.5);
    assertThat(hour.<Long>getAs("mean_fare_cents")).isEqualTo(1501); // 1500.5 half up
    assertThat(hour.<Long>getAs("tips_sum_cents")).isEqualTo(30);
  }
}
