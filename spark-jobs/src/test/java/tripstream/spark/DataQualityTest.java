package tripstream.spark;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.to_date;
import static org.assertj.core.api.Assertions.assertThat;
import static tripstream.spark.Fixtures.completed;
import static tripstream.spark.Fixtures.eventRow;
import static tripstream.spark.Fixtures.requested;
import static tripstream.spark.Fixtures.started;
import static tripstream.spark.Fixtures.t;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Each check against a fixture that passes and one built to make it fail. */
class DataQualityTest {
  private final SparkSession spark = LocalSpark.get(Map.of());

  private static final StructType PARITY =
      new StructType().add("category", DataTypes.StringType).add("count", DataTypes.LongType);

  private DataQuality.Result check(
      String name, List<Row> raw, List<Row> late, List<Row> trailing, List<Row> parity) {
    Fixtures.events(spark, raw).createOrReplaceTempView("day_raw");
    Fixtures.events(spark, late).createOrReplaceTempView("day_late");
    Fixtures.events(spark, trailing)
        .withColumn("day", to_date(col("event_time")))
        .createOrReplaceTempView("trailing");
    spark.createDataFrame(parity, PARITY).createOrReplaceTempView("parity");
    DataQuality.Check c =
        DataQuality.CHECKS.stream().filter(x -> x.name().equals(name)).findFirst().orElseThrow();
    return DataQuality.evaluate(spark, c);
  }

  private DataQuality.Result check(String name, List<Row> raw, List<Row> late) {
    return check(name, raw, late, List.of(), List.of());
  }

  private static List<Row> requests(String prefix, int n, int weeksBefore) {
    return IntStream.range(0, n)
        .mapToObj(
            i ->
                eventRow(
                    prefix + i + "/req",
                    prefix + i,
                    "TripRequested",
                    t("12:00:00").minus(Duration.ofDays(7L * weeksBefore)),
                    1))
        .toList();
  }

  private static List<Row> trailing(int perDay, int weeks) {
    List<Row> rows = new ArrayList<>();
    for (int w = 1; w <= weeks; w++) {
      rows.addAll(requests("w" + w + "-", perDay, w));
    }
    return rows;
  }

  private static Row trip(String id, int distanceM, int durationS, long fareCents) {
    return eventRow(
        id + "/do",
        id,
        "TripCompleted",
        t("12:30:00"),
        1,
        null,
        1,
        distanceM,
        durationS,
        fareCents,
        0L,
        0L,
        0L,
        0L,
        0L,
        900L);
  }

  @Test
  void volumeAgainstTheSameWeekdayOverFourWeeks() {
    List<Row> today = requests("d-", 10, 0);
    String name = "volume_vs_trailing_weekdays";
    DataQuality.Result same = check(name, today, List.of(), trailing(10, 4), List.of());
    assertThat(same.value()).isEqualTo(1.0);
    assertThat(same.rows()).isEqualTo(10);
    assertThat(same.passed()).isTrue();

    DataQuality.Result half = check(name, today, List.of(), trailing(20, 4), List.of());
    assertThat(half.value()).isEqualTo(0.5);
    assertThat(half.passed()).isFalse();

    DataQuality.Result short_ = check(name, today, List.of(), trailing(20, 3), List.of());
    assertThat(short_.value()).as("three weeks of history: not evaluated").isNull();
    assertThat(short_.passed()).isTrue();
  }

  @Test
  void identicalCopiesAreNotDuplicatesButConflictingOnesAre() {
    Row r = requested("a", "12:00:00", 1);
    assertThat(check("duplicate_event_ids", List.of(r, r), List.of(r)).passed()).isTrue();
    DataQuality.Result conflict =
        check("duplicate_event_ids", List.of(r), List.of(requested("a", "12:00:00", 2)));
    assertThat(conflict.value()).isEqualTo(1.0);
    assertThat(conflict.passed()).isFalse();
  }

  @Test
  void requiredFieldsPerEventType() {
    Row good = completed("a", "12:30:00", 1, 1500, 0);
    assertThat(check("required_fields_null", List.of(good), List.of()).passed()).isTrue();
    Row noFare = trip("b", 1000, 600, 0);
    Object[] v = new Object[noFare.length()];
    for (int i = 0; i < v.length; i++) {
      v[i] = noFare.get(i);
    }
    v[9] = null;
    DataQuality.Result r =
        check("required_fields_null", List.of(good), List.of(RowFactory.create(v)));
    assertThat(r.value()).isEqualTo(1.0);
    assertThat(r.passed()).isFalse();
  }

  @Test
  void waitTimeRange() {
    assertThat(
            check(
                    "wait_time_out_of_range",
                    List.of(started("a", "12:05:00", 1, "12:00:00")),
                    List.of())
                .passed())
        .isTrue();
    DataQuality.Result r =
        check(
            "wait_time_out_of_range",
            List.of(
                started("a", "12:05:00", 1, "12:00:00"), started("b", "14:00:00", 1, "12:00:00")),
            List.of());
    assertThat(r.value()).isEqualTo(0.5);
    assertThat(r.passed()).isFalse();
  }

  @Test
  void speedRange() {
    assertThat(check("speed_out_of_range", List.of(trip("a", 1000, 600, 1500)), List.of()).passed())
        .isTrue();
    // 100 km in 10 minutes.
    assertThat(
            check("speed_out_of_range", List.of(trip("a", 100_000, 600, 1500)), List.of()).passed())
        .isFalse();
  }

  @Test
  void farePerMileRange() {
    assertThat(
            check("fare_per_mile_out_of_range", List.of(trip("a", 1609, 600, 1500)), List.of())
                .passed())
        .isTrue();
    // $500 for one mile.
    assertThat(
            check("fare_per_mile_out_of_range", List.of(trip("a", 1609, 600, 50_000)), List.of())
                .passed())
        .isFalse();
  }

  @Test
  void lateShare() {
    Row a = requested("a", "12:00:00", 1);
    Row b = requested("b", "12:00:00", 1);
    assertThat(check("late_share", List.of(a, b), List.of()).value()).isZero();
    DataQuality.Result r = check("late_share", List.of(a), List.of(b));
    assertThat(r.value()).isEqualTo(0.5);
    assertThat(r.passed()).isFalse();
  }

  @Test
  void parityUnexplained() {
    String name = "parity_unexplained";
    List<Row> explained =
        List.of(RowFactory.create("match", 40L), RowFactory.create("differs_late", 2L));
    assertThat(check(name, List.of(), List.of(), List.of(), explained).passed()).isTrue();
    DataQuality.Result r =
        check(
            name,
            List.of(),
            List.of(),
            List.of(),
            List.of(
                RowFactory.create("match", 40L),
                RowFactory.create("differs_unexplained", 2L),
                RowFactory.create("stream_only_unexplained", 1L)));
    assertThat(r.value()).isEqualTo(3.0);
    assertThat(r.passed()).isFalse();
  }
}
