package tripstream.flink;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.IcebergSink;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import tripstream.events.TripEvent;
import tripstream.tables.Catalogs;
import tripstream.tables.Tables;

/**
 * trip-events → per-partition lateness → dedupe → per-zone 5-minute windows → Iceberg (events_raw,
 * zone_metrics_5m, events_late), Cassandra and Redis. Iceberg tables are written exactly-once: data
 * files are committed with the checkpoint that covers them. Cassandra and Redis get every firing at
 * least once, as idempotent writes.
 */
public final class ZoneMetricsJob {
  /** Longer than any outage the failure suite injects (60 s plus the store's restart). */
  private static final Duration SERVING_TIMEOUT = Duration.ofMinutes(10);

  /** Rows in flight per subtask and store. */
  private static final int SERVING_CAPACITY = 100;

  private ZoneMetricsJob() {}

  public static void main(String[] args) throws Exception {
    JobSettings s = JobSettings.fromArgs(args);
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment(jobConfig());
    build(env, s);
    env.execute("zone-metrics");
  }

  /**
   * Job-level settings that must hold wherever the job runs. Checkpoint and savepoint locations
   * come from the cluster configuration.
   */
  static Configuration jobConfig() {
    Configuration c = new Configuration();
    c.set(StateBackendOptions.STATE_BACKEND, "rocksdb");
    c.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, true);
    return c;
  }

  /**
   * Kafka 4 clients rebootstrap when every broker is unreachable, which drops the cached topic ids.
   * After a broker restart the first fetch then opens a session by topic name and the next ones
   * address it by topic id; Redpanda answers that session with no data, forever, rather than
   * FETCH_SESSION_TOPIC_ID_ERROR. With a single bootstrap address rebootstrapping gains nothing.
   */
  static final Map<String, String> CONSUMER_PROPERTIES =
      Map.of("metadata.recovery.strategy", "none");

  static void build(StreamExecutionEnvironment env, JobSettings s) {
    env.enableCheckpointing(s.checkpointInterval().toMillis(), CheckpointingMode.EXACTLY_ONCE);

    KafkaSourceBuilder<Ingested> source =
        KafkaSource.<Ingested>builder()
            .setBootstrapServers(s.bootstrapServers())
            .setTopics(s.topic())
            .setGroupId(s.groupId())
            .setDeserializer(new IngestDeserializer(s.registryUrl()))
            .setProperty("partition.discovery.interval.ms", "60000");
    CONSUMER_PROPERTIES.forEach(source::setProperty);
    if (s.bounded()) {
      source
          .setStartingOffsets(OffsetsInitializer.earliest())
          .setBounded(OffsetsInitializer.latest());
    } else {
      source.setStartingOffsets(committedOrEarliest());
    }

    SingleOutputStreamOperator<TripEvent> onTime =
        env.fromSource(source.build(), Watermarks.strategy(), "trip-events")
            .uid("kafka-source")
            .map(new LateByPartition())
            .uid("late-by-partition")
            .name("lateness by partition")
            .keyBy(i -> i.event().getEventId())
            .process(new DedupeByEventId())
            .uid("dedupe")
            .name("dedupe by event_id");
    DataStream<TripEvent> late = onTime.getSideOutput(LateByPartition.TOO_LATE);

    sink(
        onTime
            .union(late)
            .map(Rows::event)
            .returns(Rows.typeOf(Tables.EVENT_SCHEMA))
            .uid("raw-rows"),
        s,
        Tables.EVENTS_RAW,
        Tables.EVENT_SCHEMA,
        false);

    SingleOutputStreamOperator<ZoneMetrics.Row> metrics = ZoneWindows.apply(onTime);
    sink(
        metrics
            .map(Rows::metrics)
            .returns(Rows.typeOf(Tables.ZONE_METRICS_SCHEMA))
            .uid("metric-rows"),
        s,
        Tables.ZONE_METRICS_5M,
        Tables.ZONE_METRICS_SCHEMA,
        true);

    sink(
        late.map(new CountLate("lateDropped"))
            .returns(Rows.typeOf(Tables.EVENT_SCHEMA))
            .uid("late-rows")
            .name("too-late events")
            .union(
                metrics
                    .getSideOutput(ZoneWindows.TOO_LATE)
                    .map(new CountLate("lateAtWindow"))
                    .returns(Rows.typeOf(Tables.EVENT_SCHEMA))
                    .uid("window-late-rows")
                    .name("too late at the window")),
        s,
        Tables.EVENTS_LATE,
        Tables.EVENT_SCHEMA,
        false);

    serve(metrics, s);
  }

  /**
   * Async I/O with the drivers rather than a connector: there is no Cassandra connector release for
   * Flink 2.x. A full in-flight queue blocks the window's output, so a slow or absent store becomes
   * backpressure; in-flight rows are part of each checkpoint and are re-sent after a restart. A
   * write still failing after the timeout fails the job, which restarts from the last checkpoint.
   * Redis gets the same treatment rather than being skipped while down: a skipped write would leave
   * the previous window in Redis, looking current until the TTL ran out.
   */
  private static void serve(DataStream<ZoneMetrics.Row> metrics, JobSettings s) {
    AsyncDataStream.unorderedWait(
            metrics,
            new CassandraUpserts(s.cassandraContactPoint(), s.cassandraDatacenter()),
            SERVING_TIMEOUT.toMillis(),
            TimeUnit.MILLISECONDS,
            SERVING_CAPACITY)
        .uid("cassandra-upserts")
        .name("cassandra upserts")
        .sinkTo(new DiscardingSink<>())
        .uid("cassandra-done")
        .name("cassandra done");
    AsyncDataStream.unorderedWait(
            metrics,
            new RedisLatest(s.redisUri(), s.redisTtl()),
            SERVING_TIMEOUT.toMillis(),
            TimeUnit.MILLISECONDS,
            SERVING_CAPACITY)
        .uid("redis-latest")
        .name("redis latest")
        .sinkTo(new DiscardingSink<>())
        .uid("redis-done")
        .name("redis done");
  }

  /**
   * Offsets are restored from checkpoints; committed offsets only seed a fresh start and feed
   * consumer-lag monitoring. The connector's only fallback-capable overload takes Kafka's
   * deprecated OffsetResetStrategy.
   */
  @SuppressWarnings("deprecation")
  private static OffsetsInitializer committedOrEarliest() {
    return OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
  }

  private static void sink(
      DataStream<RowData> rows,
      JobSettings s,
      org.apache.iceberg.catalog.TableIdentifier table,
      org.apache.iceberg.Schema schema,
      boolean upsert) {
    IcebergSink.Builder b =
        IcebergSink.forRowData(rows)
            .tableLoader(
                TableLoader.fromCatalog(
                    CatalogLoader.custom(
                        Catalogs.NAME,
                        s.catalog(),
                        new org.apache.hadoop.conf.Configuration(false),
                        Catalogs.IMPL),
                    table))
            // Write the columns this build knows, by name, rather than whatever the table has
            // now: a migration can then add an optional column while this job keeps running.
            .resolvedSchema(FlinkSchemaUtil.toResolvedSchema(schema))
            .uidSuffix(table.name());
    if (upsert) {
      // Re-fired windows replace the earlier row. Iceberg writes an equality delete per upsert;
      // compaction (batch maintenance) folds them away.
      b.upsert(true).equalityFieldColumns(List.of("zone_id", "window_start"));
    }
    b.append();
  }

  static final class CountLate extends RichMapFunction<TripEvent, RowData> {
    private final String counterName;
    private transient Counter counter;

    CountLate(String counterName) {
      this.counterName = counterName;
    }

    @Override
    public void open(OpenContext ctx) {
      counter = getRuntimeContext().getMetricGroup().counter(counterName);
    }

    @Override
    public RowData map(TripEvent e) {
      counter.inc();
      return Rows.event(e);
    }
  }
}
