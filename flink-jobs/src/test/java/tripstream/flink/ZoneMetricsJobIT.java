package tripstream.flink;

import static org.assertj.core.api.Assertions.assertThat;

import com.datastax.oss.driver.api.core.CqlSession;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Replays the fixture exactly as the Go replayer sends it with the default disorder profile
 * (producer/internal/tlc/testdata/events.disordered.jsonl, duplicates and late events included),
 * runs the job to completion on a MiniCluster, and checks every store against the reference.
 */
@Tag("integration")
class ZoneMetricsJobIT {
  @BeforeAll
  static void start() throws Exception {
    TestStack.start();
  }

  @ParameterizedTest(name = "{0} partitions, parallelism {1}")
  @CsvSource({"1, 1", "12, 2"})
  void everyStoreMatchesTheReference(int partitions, int parallelism, @TempDir Path checkpoints)
      throws Exception {
    String topic = "trip-events-p" + partitions;
    String bootstrap = TestStack.REDPANDA.getBootstrapServers();
    String registry = TestStack.REDPANDA.getSchemaRegistryAddress();
    TopicEvents.createTopic(bootstrap, topic, partitions);
    TopicEvents.produce(
        bootstrap, registry, topic, TestEvents.readJsonl("events.disordered.jsonl"));
    TestStack.reset();

    Configuration conf = ZoneMetricsJob.jobConfig();
    conf.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpoints.toUri().toString());
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
    env.setParallelism(parallelism);
    ZoneMetricsJob.build(env, TestStack.settings(topic, Duration.ofSeconds(1)));
    env.execute("zone-metrics-it");

    List<TopicEvents.Polled> sent = TopicEvents.read(bootstrap, registry, topic);
    assertThat(ReferenceZoneMetrics.tooLate(sent)).isNotEmpty();
    assertThat(ReferenceZoneMetrics.expected(sent)).hasSizeGreaterThan(1000);
    try (CqlSession cassandra = TestStack.cassandraSession(true)) {
      assertThat(Invariants.check(sent, TestStack.stores(cassandra))).isEmpty();
    }
  }
}
