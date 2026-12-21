package tripstream.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

class ZoneDirectoryTest {
  private final ZoneRepository repository = mock(ZoneRepository.class);
  private final ZoneDirectory zones =
      new ZoneDirectory(repository, new ApiSettings(null, Duration.ofMinutes(5)));

  @Test
  void emptyTableIsUnavailableAndNotCached() {
    when(repository.all())
        .thenReturn(List.of())
        .thenReturn(List.of(new Zone(161, "Manhattan", "Midtown Center", "Yellow Zone", false)));

    assertThatThrownBy(() -> zones.get(161))
        .isInstanceOfSatisfying(
            ApiException.class,
            e -> {
              assertThat(e.status()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
              assertThat(e.type()).isEqualTo("zones-not-loaded");
            });
    // Loaded right after make zones-load, not after the refresh interval.
    assertThat(zones.get(161)).map(Zone::name).contains("Midtown Center");
    assertThat(zones.size()).isEqualTo(1);
  }
}
