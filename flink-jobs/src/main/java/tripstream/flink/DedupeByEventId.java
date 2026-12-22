package tripstream.flink;

import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import tripstream.events.TripEvent;

/**
 * Keyed by event_id: passes the first copy of each event and drops the rest. Too-late first copies
 * go to {@link LateByPartition#TOO_LATE}. Copies of an event share a partition (the key is
 * trip_id), so a later copy is never on time when the first was late.
 */
public final class DedupeByEventId extends KeyedProcessFunction<String, Ingested, TripEvent> {
  /**
   * Processing-time TTL. An event's copies matter only while its window can still change: the
   * event-time horizon is out-of-orderness + allowed lateness + window = 1 + 3 + 5 = 9 min. At
   * replay speed >= 1x that is at most 9 min of wall time; one hour leaves margin for slow
   * checkpoints and restarts. A copy arriving later than that is late anyway (it goes to
   * events_late, and the daily rebuild dedupes it).
   */
  private static final Duration TTL = Duration.ofHours(1);

  private transient ValueState<Boolean> seen;
  private transient Counter duplicates;

  @Override
  public void open(OpenContext ctx) {
    ValueStateDescriptor<Boolean> d = new ValueStateDescriptor<>("seen", Boolean.class);
    d.enableTimeToLive(
        StateTtlConfig.newBuilder(TTL)
            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .cleanupInRocksdbCompactFilter(10_000)
            .build());
    seen = getRuntimeContext().getState(d);
    duplicates = getRuntimeContext().getMetricGroup().counter("duplicatesDropped");
  }

  @Override
  public void processElement(Ingested in, Context ctx, Collector<TripEvent> out) throws Exception {
    if (seen.value() != null) {
      duplicates.inc();
      return;
    }
    seen.update(true);
    if (in.tooLate()) {
      ctx.output(LateByPartition.TOO_LATE, in.event());
    } else {
      out.collect(in.event());
    }
  }
}
