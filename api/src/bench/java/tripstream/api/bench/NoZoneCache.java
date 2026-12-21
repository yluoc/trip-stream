package tripstream.api.bench;

import java.util.SortedMap;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import tripstream.api.ApiSettings;
import tripstream.api.Zone;
import tripstream.api.ZoneDirectory;
import tripstream.api.ZoneRepository;

/** Profile bench-nocache: zone metadata read from Postgres on every lookup, for the load test. */
@Configuration
@Profile("bench-nocache")
public class NoZoneCache {
  @Bean
  @Primary
  ZoneDirectory uncachedZones(ZoneRepository repository, ApiSettings settings) {
    return new ZoneDirectory(repository, settings) {
      @Override
      protected SortedMap<Integer, Zone> all() {
        return load();
      }
    };
  }
}
