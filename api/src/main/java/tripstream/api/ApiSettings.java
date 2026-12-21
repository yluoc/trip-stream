package tripstream.api;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Settings under {@code tripstream.} in application.yml. */
@ConfigurationProperties("tripstream")
public record ApiSettings(Cassandra cassandra, Duration zonesRefresh) {
  public record Cassandra(String contactPoint, String datacenter, Duration requestTimeout) {}
}
