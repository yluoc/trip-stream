package tripstream.api;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

/** {@code cassandra} in /actuator/health; part of readiness, since series and rankings need it. */
@Component("cassandra")
public class CassandraHealth implements HealthIndicator {
  private final CassandraStore store;

  public CassandraHealth(CassandraStore store) {
    this.store = store;
  }

  @Override
  public Health health() {
    String version = store.releaseVersion().orElse(null);
    if (version == null) {
      return Health.down().build();
    }
    // Throws, so DOWN with the error, until make cassandra-migrate has created the tables.
    store.checkTables();
    return Health.up().withDetail("version", version).build();
  }
}
