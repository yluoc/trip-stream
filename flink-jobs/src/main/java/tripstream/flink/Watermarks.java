package tripstream.flink;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;

/** Event-time watermarks, generated per Kafka partition (split) by the source. */
public final class Watermarks {
  /**
   * Covers all on-time disorder measured per partition on a real day with the default disorder
   * profile: p99.5 is 56 s and on-time delays never exceed 60 s. See
   * bench/results/flink/lateness.txt and DESIGN.md.
   */
  public static final Duration OUT_OF_ORDERNESS = Duration.ofSeconds(60);

  /**
   * A partition with no records for this long (wall time) stops holding the watermark back. The
   * replayer emits in global event-time order, so a partition that resumes is not behind.
   */
  public static final Duration IDLENESS = Duration.ofMinutes(1);

  private Watermarks() {}

  public static WatermarkStrategy<Ingested> strategy() {
    return WatermarkStrategy.<Ingested>forGenerator(ctx -> new Advancing<>(OUT_OF_ORDERNESS))
        .withTimestampAssigner((e, ts) -> e.event().getEventTime().toEpochMilli())
        .withIdleness(IDLENESS);
  }

  /**
   * Bounded out-of-orderness that emits on the event that advances it, not on a timer. Which events
   * are late then depends only on the order records are read in, not on wall-clock timing, so
   * window firings are reproducible too. {@link LateByPartition} applies the same formula. Cost:
   * one watermark per distinct event-time millisecond per partition, at most.
   */
  static final class Advancing<T> implements WatermarkGenerator<T> {
    private final long boundMs;
    private long maxTs = Long.MIN_VALUE;
    private long emitted = Long.MIN_VALUE;

    Advancing(Duration bound) {
      this.boundMs = bound.toMillis();
    }

    @Override
    public void onEvent(T event, long ts, WatermarkOutput out) {
      if (ts <= maxTs) {
        return;
      }
      maxTs = ts;
      long wm = ts - boundMs - 1;
      if (wm > emitted) {
        emitted = wm;
        out.emitWatermark(new Watermark(wm));
      }
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput out) {
      if (emitted != Long.MIN_VALUE) {
        out.emitWatermark(new Watermark(emitted));
      }
    }
  }
}
