package tripstream.spark;

import static org.assertj.core.api.Assertions.assertThat;
import static tripstream.spark.Fixtures.completed;
import static tripstream.spark.Fixtures.requested;
import static tripstream.spark.Fixtures.t;

import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;

class ParityCheckTest {
  private final SparkSession spark = LocalSpark.get(Map.of());

  private static Row window(int zone, String start, long requests) {
    return RowFactory.create(
        zone,
        t(start),
        t(start).plusSeconds(300),
        requests,
        0L,
        null,
        null,
        0L,
        null,
        0L,
        null,
        0L);
  }

  @Test
  void categorisesEveryWindow() {
    List<Row> rebuilt =
        List.of(
            window(1, "12:00:00", 5), // same
            window(2, "12:00:00", 6), // the stream had 5; a late request explains it
            window(3, "12:00:00", 6), // the stream had 5; nothing explains it
            window(4, "12:00:00", 1), // only late events
            window(5, "12:00:00", 1)); // missing from the stream, unexplained
    List<Row> stream =
        List.of(
            window(1, "12:00:00", 5),
            window(2, "12:00:00", 5),
            window(3, "12:00:00", 5),
            window(6, "12:00:00", 1)); // the rebuild lost it
    List<Row> late =
        List.of(
            requested("x", "12:03:00", 2),
            requested("y", "12:01:00", 4),
            completed("z", "12:07:00", 3, 100, 0)); // another window: explains nothing here
    Map<String, Long> got =
        ParityCheck.compare(
            spark,
            Fixtures.metrics(spark, rebuilt),
            Fixtures.metrics(spark, stream),
            Fixtures.events(spark, late));
    assertThat(got)
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                "match", 1L,
                "differs_late", 1L,
                "differs_unexplained", 1L,
                "rebuild_only_late", 1L,
                "rebuild_only_unexplained", 1L,
                "stream_only_unexplained", 1L));
  }
}
