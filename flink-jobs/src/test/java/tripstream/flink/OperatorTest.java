package tripstream.flink;

import static org.assertj.core.api.Assertions.assertThat;
import static tripstream.flink.TestEvents.completed;
import static tripstream.flink.TestEvents.requested;
import static tripstream.flink.TestEvents.started;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkOutputMultiplexer;
import org.apache.flink.api.common.eventtime.WatermarksWithIdleness;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.StreamMap;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.apache.flink.util.clock.ManualClock;
import org.junit.jupiter.api.Test;
import tripstream.events.TripEvent;

/** The job's operators in Flink's test harnesses, on hand-built events. */
class OperatorTest {
  private static final long WINDOW_END = Instant.parse("2025-01-15T13:05:00Z").toEpochMilli();
  private static final long LATENESS = ZoneWindows.ALLOWED_LATENESS.toMillis();

  /** The production window operator, lifted out of the DataStream graph. */
  @SuppressWarnings("unchecked")
  private static KeyedOneInputStreamOperatorTestHarness<Integer, TripEvent, ZoneMetrics.Row>
      windowHarness() throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    DataStream<TripEvent> in = env.fromData(requested("seed", 1, "2025-01-15T13:00:00Z"));
    var transform =
        (OneInputTransformation<TripEvent, ZoneMetrics.Row>)
            ZoneWindows.apply(in).getTransformation();
    var h =
        new KeyedOneInputStreamOperatorTestHarness<>(
            transform.getOperator(), TripEvent::getZoneId, Types.INT);
    h.open();
    return h;
  }

  private static void add(
      KeyedOneInputStreamOperatorTestHarness<Integer, TripEvent, ZoneMetrics.Row> h, TripEvent e)
      throws Exception {
    h.processElement(e, e.getEventTime().toEpochMilli());
  }

  @Test
  void windowFiresWhenWatermarkPassesItsEnd() throws Exception {
    try (var h = windowHarness()) {
      add(h, requested("a", 7, "2025-01-15T13:01:00Z"));
      add(h, started("b", 7, "2025-01-15T13:02:00Z", "2025-01-15T13:00:00Z"));
      add(h, completed("c", 7, "2025-01-15T13:04:59Z", 1500));

      h.processWatermark(WINDOW_END - 2);
      assertThat(h.extractOutputValues()).isEmpty();

      h.processWatermark(WINDOW_END - 1);
      List<ZoneMetrics.Row> out = h.extractOutputValues();
      assertThat(out).hasSize(1);
      ZoneMetrics.Row r = out.get(0);
      assertThat(r.zoneId()).isEqualTo(7);
      assertThat(r.windowStart()).isEqualTo(Instant.parse("2025-01-15T13:00:00Z"));
      assertThat(r.requests()).isEqualTo(1);
      assertThat(r.pickups()).isEqualTo(1);
      assertThat(r.waitP50S()).isEqualTo(120);
      assertThat(r.completions()).isEqualTo(1);
      assertThat(r.meanFareCents()).isEqualTo(1500);
    }
  }

  @Test
  void lateEventWithinAllowedLatenessRefiresWithUpdatedRow() throws Exception {
    try (var h = windowHarness()) {
      add(h, requested("a", 7, "2025-01-15T13:01:00Z"));
      h.processWatermark(WINDOW_END + LATENESS - 2);
      add(h, requested("late", 7, "2025-01-15T13:03:00Z"));

      List<ZoneMetrics.Row> out = h.extractOutputValues();
      assertThat(out).extracting(ZoneMetrics.Row::requests).containsExactly(1L, 2L);
      assertThat(out)
          .extracting(ZoneMetrics.Row::windowStart)
          .containsOnly(out.get(0).windowStart());
      assertThat(h.getSideOutput(ZoneWindows.TOO_LATE)).isNull();
    }
  }

  @Test
  void eventPastAllowedLatenessGoesToSideOutput() throws Exception {
    try (var h = windowHarness()) {
      add(h, requested("a", 7, "2025-01-15T13:01:00Z"));
      h.processWatermark(WINDOW_END + LATENESS - 1);
      TripEvent tooLate = requested("late", 7, "2025-01-15T13:03:00Z");
      add(h, tooLate);

      assertThat(h.extractOutputValues()).extracting(ZoneMetrics.Row::requests).containsExactly(1L);
      assertThat(h.getSideOutput(ZoneWindows.TOO_LATE))
          .extracting(StreamRecord::getValue)
          .containsExactly(tooLate);
    }
  }

  @Test
  void duplicatesAreDroppedAndTooLateFirstCopiesGoToTheSideOutput() throws Exception {
    try (var h =
        ProcessFunctionTestHarnesses.forKeyedProcessFunction(
            new DedupeByEventId(), (Ingested i) -> i.event().getEventId(), Types.STRING)) {
      TripEvent a = requested("a", 1, "2025-01-15T13:00:00Z");
      TripEvent b = requested("b", 1, "2025-01-15T13:00:01Z");
      TripEvent c = requested("c", 1, "2025-01-15T12:00:00Z");
      h.processElement(new Ingested(0, a, false), 1);
      h.processElement(new Ingested(0, b, false), 2);
      h.processElement(new Ingested(0, a, false), 3);
      h.processElement(new Ingested(0, TripEvent.newBuilder(b).build(), false), 4);
      h.processElement(new Ingested(0, c, true), 5);
      h.processElement(new Ingested(0, c, true), 6);
      assertThat(h.extractOutputValues()).containsExactly(a, b);
      assertThat(h.getSideOutput(LateByPartition.TOO_LATE))
          .extracting(StreamRecord::getValue)
          .containsExactly(c);
    }
  }

  /**
   * Each partition is judged against its own watermark: a 13:00 event is too late after 13:10 on
   * its partition, but not after 13:10 on another one.
   */
  @Test
  void lateIsDecidedPerPartition() throws Exception {
    try (var h = lateHarness()) {
      h.open();
      h.processElement(in(0, requested("p0", 1, "2025-01-15T13:10:00Z")), 0);
      h.processElement(in(1, requested("p1", 1, "2025-01-15T13:00:00Z")), 0);
      h.processElement(in(0, requested("late", 1, "2025-01-15T13:00:00Z")), 0);
      // DriverArrived changes no metric, so it is never too late.
      h.processElement(in(0, TestEvents.arrived("arr", 1, "2025-01-15T13:00:00Z")), 0);
      assertThat(h.extractOutputValues())
          .extracting(i -> i.event().getEventId() + "=" + i.tooLate())
          .containsExactly("p0/req=false", "p1/req=false", "late/req=true", "arr/arr=false");
    }
  }

  /** The boundary is Flink's: window end − 1 + allowed lateness <= watermark. */
  @Test
  void tooLateBoundaryMatchesTheWindowOperator() {
    long ts = Instant.parse("2025-01-15T13:03:00Z").toEpochMilli();
    assertThat(LateByPartition.tooLate(ts, WINDOW_END + LATENESS - 2)).isFalse();
    assertThat(LateByPartition.tooLate(ts, WINDOW_END + LATENESS - 1)).isTrue();
  }

  /**
   * After a restore, possibly on another subtask, a partition's maximum event time is what it was
   * at the checkpoint, so replayed records are judged exactly as before the failure.
   */
  @Test
  void partitionWatermarksSurviveRestoreOnAnySubtask() throws Exception {
    OperatorSubtaskState snapshot;
    try (var h = lateHarness()) {
      h.open();
      h.processElement(in(3, requested("p3", 1, "2025-01-15T13:10:00Z")), 0);
      snapshot = h.snapshot(1, 1);
    }
    try (var h = lateHarness()) {
      h.initializeState(snapshot);
      h.open();
      h.processElement(in(3, requested("late", 1, "2025-01-15T13:00:00Z")), 0);
      assertThat(h.extractOutputValues()).extracting(Ingested::tooLate).containsExactly(true);
    }
  }

  private static OneInputStreamOperatorTestHarness<Ingested, Ingested> lateHarness()
      throws Exception {
    return new OneInputStreamOperatorTestHarness<>(new StreamMap<>(new LateByPartition()));
  }

  private static Ingested in(int partition, TripEvent e) {
    return new Ingested(partition, e, false);
  }

  /**
   * Two splits through the same multiplexer the Kafka source uses: once the quiet split has been
   * idle for IDLENESS, the combined watermark follows the active one.
   */
  @Test
  void idlePartitionDoesNotStallWatermarks() {
    List<Long> combined = new ArrayList<>();
    WatermarkOutputMultiplexer mux = new WatermarkOutputMultiplexer(recording(combined));
    mux.registerNewOutput("active");
    mux.registerNewOutput("quiet");
    // A ManualClock reading of 0 means "not started" to the idleness timer.
    ManualClock clock = new ManualClock(1);
    WatermarkGenerator<TripEvent> active = generator(clock);
    WatermarkGenerator<TripEvent> quiet = generator(clock);

    emit(quiet, mux, "quiet", requested("q", 1, "2025-01-15T13:00:00Z"));
    emit(active, mux, "active", requested("a1", 1, "2025-01-15T13:00:00Z"));
    emit(active, mux, "active", requested("a2", 1, "2025-01-15T13:30:00Z"));
    periodic(active, quiet, mux);
    // The idleness timer needs one periodic call to see activity stop and one to start timing.
    periodic(active, quiet, mux);
    long held = Instant.parse("2025-01-15T13:00:00Z").toEpochMilli() - 60_001;
    assertThat(combined).last().isEqualTo(held);

    clock.advanceTime(Watermarks.IDLENESS.plusSeconds(1));
    periodic(active, quiet, mux);
    emit(active, mux, "active", requested("a3", 1, "2025-01-15T13:31:00Z"));
    long advanced = Instant.parse("2025-01-15T13:31:00Z").toEpochMilli() - 60_001;
    assertThat(combined).last().isEqualTo(advanced);
  }

  @Test
  void watermarkTrailsMaxEventTimeByTheBound() {
    List<Long> wms = new ArrayList<>();
    var g = new Watermarks.Advancing<TripEvent>(Watermarks.OUT_OF_ORDERNESS);
    WatermarkOutput out = recording(wms);
    for (String t : List.of("13:00:00", "13:00:30", "13:00:10", "13:00:30", "13:01:00")) {
      TripEvent e = requested("x", 1, "2025-01-15T" + t + "Z");
      g.onEvent(e, e.getEventTime().toEpochMilli(), out);
    }
    assertThat(
            wms.stream()
                .map(w -> Instant.ofEpochMilli(w + 1).toString())
                .collect(Collectors.toList()))
        .containsExactly("2025-01-15T12:59:00Z", "2025-01-15T12:59:30Z", "2025-01-15T13:00:00Z");
  }

  private static WatermarkGenerator<TripEvent> generator(ManualClock clock) {
    return new WatermarksWithIdleness<>(
        new Watermarks.Advancing<>(Watermarks.OUT_OF_ORDERNESS), Watermarks.IDLENESS, clock);
  }

  private static void emit(
      WatermarkGenerator<TripEvent> g, WatermarkOutputMultiplexer mux, String split, TripEvent e) {
    g.onEvent(e, e.getEventTime().toEpochMilli(), mux.getImmediateOutput(split));
  }

  private static void periodic(
      WatermarkGenerator<TripEvent> a,
      WatermarkGenerator<TripEvent> q,
      WatermarkOutputMultiplexer mux) {
    a.onPeriodicEmit(mux.getDeferredOutput("active"));
    q.onPeriodicEmit(mux.getDeferredOutput("quiet"));
    mux.onPeriodicEmit();
  }

  private static WatermarkOutput recording(List<Long> into) {
    return new WatermarkOutput() {
      @Override
      public void emitWatermark(Watermark w) {
        into.add(w.getTimestamp());
      }

      @Override
      public void markIdle() {}

      @Override
      public void markActive() {}
    };
  }
}
