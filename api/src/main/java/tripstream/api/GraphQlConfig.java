package tripstream.api;

import graphql.GraphQLContext;
import graphql.GraphQLError;
import graphql.GraphqlErrorBuilder;
import graphql.analysis.MaxQueryComplexityInstrumentation;
import graphql.analysis.MaxQueryDepthInstrumentation;
import graphql.execution.CoercedVariables;
import graphql.language.IntValue;
import graphql.language.StringValue;
import graphql.language.Value;
import graphql.schema.Coercing;
import graphql.schema.CoercingParseLiteralException;
import graphql.schema.CoercingParseValueException;
import graphql.schema.CoercingSerializeException;
import graphql.schema.DataFetchingEnvironment;
import graphql.schema.GraphQLScalarType;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.Map;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.graphql.execution.DataFetcherExceptionResolverAdapter;
import org.springframework.graphql.execution.ErrorType;
import org.springframework.graphql.execution.RuntimeWiringConfigurer;
import org.springframework.http.HttpStatus;

@Configuration
public class GraphQlConfig {
  /**
   * The schema has no cycles, so its own queries stop at depth 5 (topZones/zone/live/point/field);
   * the limit is for introspection, whose ofType chains nest without end. The standard
   * introspection query is 13 deep.
   */
  static final int MAX_DEPTH = 15;

  /**
   * Fields cost 1, Zone.live 5 (it may fall back to Cassandra), Zone.series 50 (one Cassandra read
   * per day); 500 allows a full ranking with live fields, or ten series.
   */
  static final int MAX_COMPLEXITY = 500;

  @Bean
  MaxQueryDepthInstrumentation maxDepth() {
    return new MaxQueryDepthInstrumentation(MAX_DEPTH);
  }

  @Bean
  MaxQueryComplexityInstrumentation maxComplexity() {
    return new MaxQueryComplexityInstrumentation(
        MAX_COMPLEXITY,
        (env, children) ->
            switch (env.getField().getName()) {
              case "series" -> 50 + children;
              case "live" -> 5 + children;
              default -> 1 + children;
            });
  }

  @Bean
  RuntimeWiringConfigurer scalars() {
    return wiring -> wiring.scalar(DATE_TIME).scalar(LONG);
  }

  @Bean
  DataFetcherExceptionResolverAdapter apiErrors() {
    return new DataFetcherExceptionResolverAdapter() {
      @Override
      protected GraphQLError resolveToSingleError(Throwable ex, DataFetchingEnvironment env) {
        if (ex instanceof ApiException e) {
          return GraphqlErrorBuilder.newError(env)
              .errorType(
                  e.status() == HttpStatus.NOT_FOUND
                      ? ErrorType.NOT_FOUND
                      : e.status().is5xxServerError()
                          ? ErrorType.INTERNAL_ERROR
                          : ErrorType.BAD_REQUEST)
              .message(e.getMessage())
              .extensions(Map.of("problem", e.type()))
              .build();
        }
        return null;
      }
    };
  }

  static final GraphQLScalarType DATE_TIME =
      GraphQLScalarType.newScalar()
          .name("DateTime")
          .coercing(
              new Coercing<Instant, String>() {
                @Override
                public String serialize(Object v, GraphQLContext c, Locale l) {
                  if (v instanceof Instant i) {
                    return i.toString();
                  }
                  throw new CoercingSerializeException("not an Instant: " + v);
                }

                @Override
                public Instant parseValue(Object v, GraphQLContext c, Locale l) {
                  return parse(v.toString(), CoercingParseValueException::new);
                }

                @Override
                public Instant parseLiteral(
                    Value<?> v, CoercedVariables vars, GraphQLContext c, Locale l) {
                  if (v instanceof StringValue s) {
                    return parse(s.getValue(), CoercingParseLiteralException::new);
                  }
                  throw new CoercingParseLiteralException("DateTime must be a string");
                }
              })
          .build();

  static final GraphQLScalarType LONG =
      GraphQLScalarType.newScalar()
          .name("Long")
          .coercing(
              new Coercing<Long, Long>() {
                @Override
                public Long serialize(Object v, GraphQLContext c, Locale l) {
                  if (v instanceof Number n) {
                    return n.longValue();
                  }
                  throw new CoercingSerializeException("not a number: " + v);
                }

                @Override
                public Long parseValue(Object v, GraphQLContext c, Locale l) {
                  if (v instanceof Number n) {
                    return n.longValue();
                  }
                  throw new CoercingParseValueException("Long must be a number");
                }

                @Override
                public Long parseLiteral(
                    Value<?> v, CoercedVariables vars, GraphQLContext c, Locale l) {
                  if (v instanceof IntValue i) {
                    return i.getValue().longValueExact();
                  }
                  throw new CoercingParseLiteralException("Long must be an integer");
                }
              })
          .build();

  private static <E extends RuntimeException> Instant parse(
      String s, java.util.function.Function<String, E> error) {
    try {
      return Instant.parse(s);
    } catch (DateTimeParseException e) {
      throw error.apply("DateTime must be ISO-8601 in UTC, e.g. 2025-01-15T08:05:00Z: " + s);
    }
  }
}
