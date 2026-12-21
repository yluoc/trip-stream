package tripstream.flink;

import java.time.Duration;
import java.time.Instant;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import tripstream.events.TripEvent;

/** Per-zone tumbling event-time windows over deduplicated events. */
public final class ZoneWindows {
  public static final Duration SIZE = Duration.ofMinutes(5);

  /**
   * A window keeps its state this long after it closes; an event arriving in that time re-fires it
   * and the sinks upsert the new row. On-time disorder is already inside the watermark bound, so
   * this is for stragglers the measurement did not show (producer retries, slow partitions after a
   * rebalance). Three minutes keeps the late-data horizon under 10 min.
   */
  public static final Duration ALLOWED_LATENESS = Duration.ofMinutes(3);

  /** Events whose window closed more than ALLOWED_LATENESS ago; written to events_late. */
  public static final OutputTag<TripEvent> TOO_LATE = new OutputTag<>("too-late") {};

  private ZoneWindows() {}

  public static SingleOutputStreamOperator<ZoneMetrics.Row> apply(DataStream<TripEvent> events) {
    return events
        .filter(ZoneMetrics::contributes)
        .uid("metric-events")
        .name("metric events")
        .keyBy(TripEvent::getZoneId)
        .window(TumblingEventTimeWindows.of(SIZE))
        .allowedLateness(ALLOWED_LATENESS)
        .sideOutputLateData(TOO_LATE)
        .aggregate(new Aggregate(), new Emit())
        .uid("zone-window")
        .name("zone 5m window");
  }

  static final class Aggregate
      implements AggregateFunction<TripEvent, ZoneMetrics.Acc, ZoneMetrics.Acc> {
    @Override
    public ZoneMetrics.Acc createAccumulator() {
      return new ZoneMetrics.Acc();
    }

    @Override
    public ZoneMetrics.Acc add(TripEvent e, ZoneMetrics.Acc acc) {
      return ZoneMetrics.add(acc, e);
    }

    @Override
    public ZoneMetrics.Acc getResult(ZoneMetrics.Acc acc) {
      return acc;
    }

    @Override
    public ZoneMetrics.Acc merge(ZoneMetrics.Acc a, ZoneMetrics.Acc b) {
      return ZoneMetrics.merge(a, b);
    }
  }

  /**
   * Emits a row per firing. A firing after the first is caused by late events within the allowed
   * lateness; the count of elements added since the previous firing is how many there were.
   */
  static final class Emit
      extends ProcessWindowFunction<ZoneMetrics.Acc, ZoneMetrics.Row, Integer, TimeWindow> {
    private static final ValueStateDescriptor<Long> FIRED =
        new ValueStateDescriptor<>("elements-at-last-fire", Long.class);
    private transient Counter lateWithinLateness;

    @Override
    public void open(OpenContext ctx) {
      lateWithinLateness = getRuntimeContext().getMetricGroup().counter("lateWithinLateness");
    }

    @Override
    public void process(
        Integer zone, Context ctx, Iterable<ZoneMetrics.Acc> accs, Collector<ZoneMetrics.Row> out)
        throws Exception {
      ZoneMetrics.Acc acc = accs.iterator().next();
      ValueState<Long> fired = ctx.windowState().getState(FIRED);
      Long before = fired.value();
      if (before != null) {
        lateWithinLateness.inc(acc.elements - before);
      }
      fired.update(acc.elements);
      TimeWindow w = ctx.window();
      out.collect(
          ZoneMetrics.result(
              zone, Instant.ofEpochMilli(w.getStart()), Instant.ofEpochMilli(w.getEnd()), acc));
    }

    @Override
    public void clear(Context ctx) {
      ctx.windowState().getState(FIRED).clear();
    }
  }
}
