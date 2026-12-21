package tripstream.api;

import com.datastax.oss.driver.api.core.DriverException;
import jakarta.validation.ConstraintViolationException;
import java.net.URI;
import java.util.List;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/**
 * Every REST error as an RFC 9457 problem: {@code type} is {@code /problems/<slug>}, a relative URI
 * reference, {@code title} the slug in words, {@code detail} what was wrong.
 */
@RestControllerAdvice(assignableTypes = RestApi.class)
// Ahead of Boot's generic problem-details handler, which handles the same Spring exceptions.
@Order(Ordered.HIGHEST_PRECEDENCE)
public class Problems {
  @ExceptionHandler(ApiException.class)
  ProblemDetail api(ApiException e) {
    ProblemDetail p = problem(e.status(), e.type(), e.getMessage());
    e.properties().forEach(p::setProperty);
    return p;
  }

  @ExceptionHandler(MethodArgumentTypeMismatchException.class)
  ProblemDetail typeMismatch(MethodArgumentTypeMismatchException e) {
    return problem(
        HttpStatus.BAD_REQUEST,
        "invalid-parameter",
        "'" + e.getValue() + "' is not a valid " + e.getName() + ".");
  }

  @ExceptionHandler(MissingServletRequestParameterException.class)
  ProblemDetail missing(MissingServletRequestParameterException e) {
    return problem(
        HttpStatus.BAD_REQUEST,
        "missing-parameter",
        "Parameter '" + e.getParameterName() + "' is required.");
  }

  @ExceptionHandler(HandlerMethodValidationException.class)
  ProblemDetail validation(HandlerMethodValidationException e) {
    List<String> errors =
        e.getParameterValidationResults().stream()
            .flatMap(
                r ->
                    r.getResolvableErrors().stream()
                        .map(
                            err ->
                                r.getMethodParameter().getParameterName()
                                    + " "
                                    + err.getDefaultMessage()))
            .toList();
    ProblemDetail p =
        problem(HttpStatus.BAD_REQUEST, "invalid-parameter", String.join("; ", errors) + ".");
    p.setProperty("errors", errors);
    return p;
  }

  @ExceptionHandler(ConstraintViolationException.class)
  ProblemDetail constraint(ConstraintViolationException e) {
    return problem(HttpStatus.BAD_REQUEST, "invalid-parameter", e.getMessage());
  }

  /** Cassandra or Postgres failed or timed out; Redis failures fall back instead. */
  @ExceptionHandler({DriverException.class, DataAccessException.class})
  ProblemDetail unavailable(RuntimeException e) {
    return problem(
        HttpStatus.SERVICE_UNAVAILABLE,
        "dependency-unavailable",
        "A store this request needs did not answer in time.");
  }

  static ProblemDetail problem(HttpStatus status, String slug, String detail) {
    ProblemDetail p = ProblemDetail.forStatusAndDetail(status, detail);
    p.setType(URI.create("/problems/" + slug));
    p.setTitle(slug.replace('-', ' '));
    return p;
  }
}
