package tripstream.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class CursorTest {
  @Test
  void roundTripsAndIsUrlSafe() {
    String c = Cursor.encode("metrics:7:5m", "1736928000000");
    assertThat(c).matches("[A-Za-z0-9_-]+");
    assertThat(Cursor.decode("metrics:7:5m", c)).isEqualTo("1736928000000");
  }

  @Test
  void rejectsACursorFromAnotherList() {
    String c = Cursor.encode("zones", "10");
    assertThatThrownBy(() -> Cursor.decode("metrics:7:5m", c))
        .isInstanceOfSatisfying(
            ApiException.class, e -> assertThat(e.type()).isEqualTo("invalid-cursor"));
  }

  @Test
  void rejectsGarbage() {
    for (String bad : new String[] {"%%%", "", "dGhpcyBpcyBub3QgYSBjdXJzb3I", "djJ8em9uZXN8MTA"}) {
      assertThatThrownBy(() -> Cursor.decode("zones", bad))
          .as(bad)
          .isInstanceOf(ApiException.class);
    }
  }
}
