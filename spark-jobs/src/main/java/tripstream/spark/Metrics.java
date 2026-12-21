package tripstream.spark;

import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.exporter.pushgateway.PushGateway;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

/**
 * Pushes run results to the Pushgateway. A push that fails is logged, not thrown: a monitoring
 * outage must not fail a batch run. Push-add replaces only the metrics pushed, so a failed run
 * leaves the group's last-success time as it was.
 */
final class Metrics {
  private Metrics() {}

  /** Group job=tripstream_batch, command=<command>. day is null for commands without one. */
  static void pushRun(
      Settings s, String command, LocalDate day, Duration took, boolean ok, Instant at) {
    PrometheusRegistry reg = new PrometheusRegistry();
    gauge(reg, "tripstream_batch_duration_seconds", "Wall time of the last run.")
        .set(took.toMillis() / 1000.0);
    if (ok) {
      gauge(reg, "tripstream_batch_last_success_timestamp_seconds", "When the last success ended.")
          .set(at.toEpochMilli() / 1000.0);
    } else {
      gauge(reg, "tripstream_batch_last_failure_timestamp_seconds", "When the last failure ended.")
          .set(at.toEpochMilli() / 1000.0);
    }
    if (ok && day != null) {
      gauge(
              reg,
              "tripstream_batch_last_success_day_timestamp_seconds",
              "Start (UTC) of the day the last successful run processed.")
          .set(ZoneMetricsSql.start(day).getEpochSecond());
    }
    push(s, reg, "tripstream_batch", "command", command);
  }

  /** One group per check (job=tripstream_dq, check=<name>), so a stage replaces its own checks. */
  static void pushChecks(Settings s, LocalDate day, List<DataQuality.Result> results) {
    for (DataQuality.Result r : results) {
      PrometheusRegistry reg = new PrometheusRegistry();
      String severity = r.check().severity().name().toLowerCase();
      severityGauge(reg, "tripstream_dq_passed", "1 if the check passed or wasn't evaluable.")
          .labelValues(severity)
          .set(r.passed() ? 1 : 0);
      if (r.value() != null) {
        severityGauge(reg, "tripstream_dq_value", "The value the check measured.")
            .labelValues(severity)
            .set(r.value());
      }
      severityGauge(reg, "tripstream_dq_threshold", "The bound the value is held to.")
          .labelValues(severity)
          .set(r.check().threshold());
      severityGauge(reg, "tripstream_dq_day_timestamp_seconds", "Start (UTC) of the day checked.")
          .labelValues(severity)
          .set(ZoneMetricsSql.start(day).getEpochSecond());
      push(s, reg, "tripstream_dq", "check", r.check().name());
    }
  }

  private static Gauge gauge(PrometheusRegistry reg, String name, String help) {
    return Gauge.builder().name(name).help(help).register(reg);
  }

  private static Gauge severityGauge(PrometheusRegistry reg, String name, String help) {
    return Gauge.builder().name(name).help(help).labelNames("severity").register(reg);
  }

  private static void push(
      Settings s, PrometheusRegistry reg, String job, String key, String value) {
    try {
      PushGateway.builder()
          .address(s.pushgateway())
          .job(job)
          .groupingKey(key, value)
          .registry(reg)
          .build()
          .pushAdd();
    } catch (Exception e) {
      System.err.println("pushgateway " + s.pushgateway() + ": " + e);
    }
  }
}
