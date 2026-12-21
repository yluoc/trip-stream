package tripstream.api;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ZonesConfig {
  @Bean
  ZoneDirectory zoneDirectory(ZoneRepository repository, ApiSettings settings) {
    return new ZoneDirectory(repository, settings);
  }
}
