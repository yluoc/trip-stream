package tripstream.flink;

import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.flink.sink.IcebergSink;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import tripstream.events.TripEvent;

/**
 * trip-events → dedupe → per-zone 5-minute windows → Iceberg (events_raw, zone_metrics_5m,
 * events_late). Iceberg tables are written exactly-once: data files are committed with the
 * checkpoint that covers them.
 */
public final class ZoneMetricsJob {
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

  static void build(StreamExecutionEnvironment env, JobSettings s) {
    env.enableCheckpointing(s.checkpointInterval().toMillis(), CheckpointingMode.EXACTLY_ONCE);

    KafkaSourceBuilder<TripEvent> source =
        KafkaSource.<TripEvent>builder()
            .setBootstrapServers(s.bootstrapServers())
            .setTopics(s.topic())
            .setGroupId(s.groupId())
            .setValueOnlyDeserializer(
                ConfluentRegistryAvroDeserializationSchema.forSpecific(
                    TripEvent.class, s.registryUrl()))
            .setProperty("partition.discovery.interval.ms", "60000");
    if (s.bounded()) {
      source
          .setStartingOffsets(OffsetsInitializer.earliest())
          .setBounded(OffsetsInitializer.latest());
    } else {
      source.setStartingOffsets(committedOrEarliest());
    }

    DataStream<TripEvent> events =
        env.fromSource(source.build(), Watermarks.strategy(), "trip-events").uid("kafka-source");

    SingleOutputStreamOperator<TripEvent> deduped =
        events
            .keyBy(TripEvent::getEventId)
            .process(new DedupeByEventId())
            .uid("dedupe")
            .name("dedupe by event_id");

    sink(
        deduped.map(Rows::event).returns(Rows.typeOf(Tables.EVENT_SCHEMA)).uid("raw-rows"),
        s,
        Tables.EVENTS_RAW,
        false);

    SingleOutputStreamOperator<ZoneMetrics.Row> metrics = ZoneWindows.apply(deduped);
    sink(
        metrics
            .map(Rows::metrics)
            .returns(Rows.typeOf(Tables.ZONE_METRICS_SCHEMA))
            .uid("metric-rows"),
        s,
        Tables.ZONE_METRICS_5M,
        true);

    sink(
        metrics
            .getSideOutput(ZoneWindows.TOO_LATE)
            .map(new CountLate())
            .returns(Rows.typeOf(Tables.EVENT_SCHEMA))
            .uid("late-rows")
            .name("too-late events"),
        s,
        Tables.EVENTS_LATE,
        false);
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
      boolean upsert) {
    IcebergSink.Builder b =
        IcebergSink.forRowData(rows)
            .tableLoader(Catalogs.tableLoader(s.catalog(), table))
            .uidSuffix(table.name());
    if (upsert) {
      // Re-fired windows replace the earlier row. Iceberg writes an equality delete per upsert;
      // compaction (batch maintenance) folds them away.
      b.upsert(true).equalityFieldColumns(List.of("zone_id", "window_start"));
    }
    b.append();
  }

  static final class CountLate extends RichMapFunction<TripEvent, RowData> {
    private transient Counter lateDropped;

    @Override
    public void open(OpenContext ctx) {
      lateDropped = getRuntimeContext().getMetricGroup().counter("lateDropped");
    }

    @Override
    public RowData map(TripEvent e) {
      lateDropped.inc();
      return Rows.event(e);
    }
  }
}
