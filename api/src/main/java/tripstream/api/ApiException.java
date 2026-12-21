package tripstream.api;

import java.util.Map;
import org.springframework.http.HttpStatus;

/**
 * A client-facing failure: an RFC 9457 problem in REST, a classified error in GraphQL. {@code type}
 * is the problem's slug; {@code properties} become problem extension members.
 */
public class ApiException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  private final HttpStatus status;
  private final String type;
  private final transient Map<String, Object> properties;

  public ApiException(HttpStatus status, String type, String detail, Map<String, Object> props) {
    super(detail);
    this.status = status;
    this.type = type;
    this.properties = props;
  }

  public static ApiException badRequest(String type, String detail) {
    return new ApiException(HttpStatus.BAD_REQUEST, type, detail, Map.of());
  }

  public static ApiException notFound(String type, String detail) {
    return new ApiException(HttpStatus.NOT_FOUND, type, detail, Map.of());
  }

  public HttpStatus status() {
    return status;
  }

  public String type() {
    return type;
  }

  public Map<String, Object> properties() {
    return properties;
  }
}
