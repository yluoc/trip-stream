package tripstream.flink;

import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.util.OutputTag;
import tripstream.events.TripEvent;

/**
 * Decides which events are too late, using only the event's own Kafka partition: an event is too
 * late if its window ended more than ALLOWED_LATENESS before that partition's watermark (the same
 * max(event_time) − bound − 1 the source computes for the split) as it stood before the event.
 *
 * <p>Flink's window operator judges lateness against the combined watermark of all partitions,
 * which depends on how reads from different partitions interleave. That changes when the job
 * replays from a checkpoint, so an event could update a window in Redis or Cassandra before a crash
 * and go to events_late after it, leaving those stores disagreeing with Iceberg for good. This rule
 * depends only on each partition's record sequence, which a replay reproduces.
 *
 * <p>It never contradicts the window operator: the combined watermark is at most the event's own
 * partition watermark (a minimum over active partitions, and the event's partition is active), so
 * an event this lets through still finds its window open. The exception is a partition coming back
 * from idleness behind the others; the replayer emits in global event-time order, so it does not.
 * The window operator's own late output stays wired to events_late and counted (lateAtWindow).
 *
 * <p>Must run chained to the source, before any shuffle, so it sees each partition's records in
 * offset order. Only events that can change a metric can be too late.
 */
final class LateByPartition extends RichMapFunction<Ingested, Ingested>
    implements CheckpointedFunction {
  static final OutputTag<TripEvent> TOO_LATE = new OutputTag<>("too-late-for-partition") {};

  private static final long BOUND = Watermarks.OUT_OF_ORDERNESS.toMillis();
  private static final long LATENESS = ZoneWindows.ALLOWED_LATENESS.toMillis();
  private static final long WINDOW = ZoneWindows.SIZE.toMillis();

  private final Map<Integer, Long> maxTs = new HashMap<>();
  private transient ListState<Tuple2<Integer, Long>> state;

  /** Whether an event at {@code ts} is too late once a partition's watermark is {@code wm}. */
  static boolean tooLate(long ts, long wm) {
    long windowEnd = ts - Math.floorMod(ts, WINDOW) + WINDOW;
    // Flink's WindowOperator.isWindowLate: maxTimestamp + allowedLateness <= watermark.
    return windowEnd - 1 + LATENESS <= wm;
  }

  @Override
  public Ingested map(Ingested in) {
    long ts = in.event().getEventTime().toEpochMilli();
    Long max = maxTs.get(in.partition());
    if (max == null || ts > max) {
      maxTs.put(in.partition(), ts);
    }
    boolean late =
        max != null && ZoneMetrics.contributes(in.event()) && tooLate(ts, max - BOUND - 1);
    return late ? in.markedTooLate() : in;
  }

  @Override
  public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
    state.clear();
    for (Map.Entry<Integer, Long> e : maxTs.entrySet()) {
      state.add(Tuple2.of(e.getKey(), e.getValue()));
    }
  }

  /**
   * Union state: after a restore or rescale every subtask sees every partition's maximum, whichever
   * subtask owned the partition before. A maximum only grows, so merging copies is safe.
   */
  @Override
  public void initializeState(FunctionInitializationContext ctx) throws Exception {
    state =
        ctx.getOperatorStateStore()
            .getUnionListState(
                new ListStateDescriptor<>(
                    "partition-max-event-time", Types.TUPLE(Types.INT, Types.LONG)));
    for (Tuple2<Integer, Long> e : state.get()) {
      maxTs.merge(e.f0, e.f1, Math::max);
    }
  }
}
