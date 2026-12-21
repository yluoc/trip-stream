package tripstream.api;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.function.Supplier;
import org.springframework.stereotype.Component;

/**
 * Times every call to Postgres, Cassandra and Redis as {@code tripstream_dependency_seconds}
 * (dependency, operation, outcome), with a histogram for percentiles.
 */
@Component
public class Dependencies {
  private final MeterRegistry registry;

  public Dependencies(MeterRegistry registry) {
    this.registry = registry;
  }

  public <T> T time(String dependency, String operation, Supplier<T> call) {
    Timer.Sample sample = Timer.start(registry);
    String outcome = "error";
    try {
      T result = call.get();
      outcome = "ok";
      return result;
    } finally {
      sample.stop(
          Timer.builder("tripstream.dependency")
              .description("Calls from the API to its stores.")
              .tags("dependency", dependency, "operation", operation, "outcome", outcome)
              .publishPercentileHistogram()
              // Redis answers in well under a millisecond; the default floor is 1 ms.
              .minimumExpectedValue(Duration.ofNanos(100_000))
              .register(registry));
    }
  }
}
