package tripstream.api;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.stereotype.Component;

/**
 * Reads the two Cassandra tables of cassandra/migrations with prepared statements. Every request
 * carries the driver's request timeout ({@code tripstream.cassandra.request-timeout}).
 */
@Component
public class CassandraStore implements DisposableBean {
  private static final String COLUMNS =
      "zone_id, window_start, window_end, requests, pickups, wait_p50_s, wait_p90_s, completions,"
          + " demand_supply_proxy_ratio, fare_sum_cents, mean_fare_cents, tips_sum_cents";

  private final CqlSession session;
  private final Dependencies deps;

  /**
   * Prepared on first use, not at startup: the API starts with the stack (make up), before make
   * cassandra-migrate has created the tables. A failed prepare is retried by the next request.
   */
  private final Map<String, PreparedStatement> prepared = new ConcurrentHashMap<>();

  public CassandraStore(ApiSettings settings, Dependencies deps) {
    ApiSettings.Cassandra c = settings.cassandra();
    String[] hostPort = c.contactPoint().split(":");
    this.session =
        CqlSession.builder()
            .addContactPoint(new InetSocketAddress(hostPort[0], Integer.parseInt(hostPort[1])))
            .withLocalDatacenter(c.datacenter())
            .withConfigLoader(
                DriverConfigLoader.programmaticBuilder()
                    .withString(DefaultDriverOption.REQUEST_CONSISTENCY, "LOCAL_ONE")
                    .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, c.requestTimeout())
                    .build())
            .build();
    this.deps = deps;
  }

  private static final String RANGE =
      "SELECT "
          + COLUMNS
          + " FROM tripstream.zone_metrics_by_zone WHERE zone_id = ? AND day = ?"
          + " AND window_start >= ? AND window_start < ? ORDER BY window_start ASC";
  private static final String NEWEST =
      "SELECT "
          + COLUMNS
          + " FROM tripstream.zone_metrics_by_zone WHERE zone_id = ? AND day = ? LIMIT 1";
  private static final String WINDOW =
      "SELECT " + COLUMNS + " FROM tripstream.zone_metrics_by_window WHERE window_start = ?";

  private PreparedStatement prepared(String cql) {
    return prepared.computeIfAbsent(cql, session::prepare);
  }

  /** Throws until every statement prepares, i.e. until the tables exist. */
  public void checkTables() {
    for (String cql : List.of(RANGE, NEWEST, WINDOW)) {
      prepared(cql);
    }
  }

  /** A zone's 5-minute windows starting in [from, to), in time order: one partition per UTC day. */
  public List<Point> range(int zone, Instant from, Instant to) {
    return deps.time(
        "cassandra",
        "range",
        () -> {
          List<CompletableFuture<List<Point>>> days = new ArrayList<>();
          LocalDate last = to.minusMillis(1).atOffset(ZoneOffset.UTC).toLocalDate();
          for (LocalDate d = day(from); !d.isAfter(last); d = d.plusDays(1)) {
            days.add(all(session.executeAsync(prepared(RANGE).bind(zone, d, from, to))));
          }
          List<Point> out = new ArrayList<>();
          for (CompletableFuture<List<Point>> f : days) {
            out.addAll(join(f));
          }
          return out;
        });
  }

  /**
   * Each zone's newest window in the partitions of {@code day} and the day before, for zones that
   * have one.
   */
  public Map<Integer, Point> newest(Collection<Integer> zones, LocalDate day) {
    return deps.time(
        "cassandra",
        "newest",
        () -> {
          Map<Integer, List<CompletableFuture<List<Point>>>> reads = new HashMap<>();
          for (int z : zones) {
            reads.put(
                z,
                List.of(
                    all(session.executeAsync(prepared(NEWEST).bind(z, day))),
                    all(session.executeAsync(prepared(NEWEST).bind(z, day.minusDays(1))))));
          }
          Map<Integer, Point> out = new HashMap<>();
          reads.forEach(
              (z, fs) -> {
                for (CompletableFuture<List<Point>> f : fs) {
                  List<Point> ps = join(f);
                  if (!ps.isEmpty()) {
                    out.putIfAbsent(z, ps.get(0));
                  }
                }
              });
          return out;
        });
  }

  /** Every zone's row for one window. */
  public List<Point> window(Instant windowStart) {
    return deps.time(
        "cassandra",
        "window",
        () -> join(all(session.executeAsync(prepared(WINDOW).bind(windowStart)))));
  }

  public Optional<String> releaseVersion() {
    Row r = session.execute("SELECT release_version FROM system.local").one();
    return Optional.ofNullable(r).map(x -> x.getString(0));
  }

  private static LocalDate day(Instant t) {
    return t.atOffset(ZoneOffset.UTC).toLocalDate();
  }

  /** Every row of the result, following pages (a day partition holds at most 288). */
  private static CompletableFuture<List<Point>> all(
      java.util.concurrent.CompletionStage<AsyncResultSet> first) {
    List<Point> out = new ArrayList<>();
    return first.toCompletableFuture().thenCompose(rs -> collect(rs, out));
  }

  private static CompletableFuture<List<Point>> collect(AsyncResultSet rs, List<Point> out) {
    for (Row r : rs.currentPage()) {
      out.add(point(r));
    }
    return rs.hasMorePages()
        ? rs.fetchNextPage().toCompletableFuture().thenCompose(next -> collect(next, out))
        : CompletableFuture.completedFuture(out);
  }

  private static <T> T join(CompletableFuture<T> f) {
    try {
      return f.join();
    } catch (CompletionException e) {
      if (e.getCause() instanceof RuntimeException re) {
        throw re;
      }
      throw e;
    }
  }

  private static Point point(Row r) {
    return new Point(
        r.getInt("zone_id"),
        r.getInstant("window_start"),
        r.getInstant("window_end"),
        r.getLong("requests"),
        r.getLong("pickups"),
        r.isNull("wait_p50_s") ? null : r.getInt("wait_p50_s"),
        r.isNull("wait_p90_s") ? null : r.getInt("wait_p90_s"),
        r.getLong("completions"),
        r.isNull("demand_supply_proxy_ratio") ? null : r.getDouble("demand_supply_proxy_ratio"),
        r.getLong("fare_sum_cents"),
        r.isNull("mean_fare_cents") ? null : r.getLong("mean_fare_cents"),
        r.isNull("tips_sum_cents") ? null : r.getLong("tips_sum_cents"));
  }

  @Override
  public void destroy() {
    session.close();
  }
}
