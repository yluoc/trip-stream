package tripstream.api;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

/**
 * {@code zones} in readiness: the endpoints need zone metadata, not Postgres itself, which they
 * reach only through the cache. A Postgres outage after the first load leaves this UP.
 */
@Component("zones")
public class ZonesHealth implements HealthIndicator {
  private final ZoneDirectory zones;

  public ZonesHealth(ZoneDirectory zones) {
    this.zones = zones;
  }

  @Override
  public Health health() {
    return Health.up().withDetail("zones", zones.size()).build();
  }
}
