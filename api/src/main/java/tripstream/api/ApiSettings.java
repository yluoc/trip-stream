package tripstream.api;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("tripstream")
public record ApiSettings(Cassandra cassandra, Duration zonesRefresh) {
  public record Cassandra(String contactPoint, String datacenter, Duration requestTimeout) {}
}
