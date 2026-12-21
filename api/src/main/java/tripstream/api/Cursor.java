package tripstream.api;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * Opaque pagination cursors: base64url of {@code v1|<kind>|<position>}, where the position is the
 * last item returned. Clients must treat them as opaque; the kind stops a cursor from one list
 * being used on another.
 */
public final class Cursor {
  private static final String VERSION = "v1";

  private Cursor() {}

  public static String encode(String kind, String position) {
    String raw = VERSION + "|" + kind + "|" + position;
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(raw.getBytes(StandardCharsets.UTF_8));
  }

  /** The position in a cursor of this kind; a bad-request problem for anything else. */
  public static String decode(String kind, String cursor) {
    String raw;
    try {
      raw = new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8);
    } catch (IllegalArgumentException e) {
      throw invalid();
    }
    String[] parts = raw.split("\\|", 3);
    if (parts.length != 3 || !parts[0].equals(VERSION) || !parts[1].equals(kind)) {
      throw invalid();
    }
    return parts[2];
  }

  private static ApiException invalid() {
    return ApiException.badRequest("invalid-cursor", "The cursor is not one this list returned.");
  }
}
