package tripstream.flink;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.flink.metrics.Counter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Retries an idempotent asynchronous write until it succeeds, backing off exponentially to {@link
 * #MAX_BACKOFF}. Rows waiting here occupy async I/O capacity, so an outage turns into backpressure
 * and consumer lag rather than lost writes; the async operator's timeout bounds the wait.
 */
final class RetryForever {
  static final Duration MAX_BACKOFF = Duration.ofSeconds(5);
  private static final long FIRST_BACKOFF_MS = 100;
  private static final Logger LOG = LoggerFactory.getLogger(RetryForever.class);

  private RetryForever() {}

  static void run(
      String what,
      Supplier<CompletionStage<?>> attempt,
      ScheduledExecutorService scheduler,
      Counter retries,
      Runnable onSuccess) {
    run(what, attempt, scheduler, retries, onSuccess, 0);
  }

  private static void run(
      String what,
      Supplier<CompletionStage<?>> attempt,
      ScheduledExecutorService scheduler,
      Counter retries,
      Runnable onSuccess,
      int failures) {
    CompletionStage<?> stage;
    try {
      stage = attempt.get();
    } catch (RuntimeException e) {
      stage = CompletableFuture.failedFuture(e);
    }
    stage.whenComplete(
        (ok, err) -> {
          if (err == null) {
            onSuccess.run();
            return;
          }
          if (failures == 0) {
            LOG.warn("{} failed; retrying until it succeeds", what, err);
          }
          retries.inc();
          long delay = Math.min(MAX_BACKOFF.toMillis(), FIRST_BACKOFF_MS << Math.min(failures, 16));
          scheduler.schedule(
              () -> run(what, attempt, scheduler, retries, onSuccess, failures + 1),
              delay,
              TimeUnit.MILLISECONDS);
        });
  }
}
