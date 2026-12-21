package tripstream.api;

import java.util.Locale;
import java.util.function.Function;

/** The metrics a ranking can order by, named as the store columns (lower case in REST). */
public enum Metric {
  REQUESTS(p -> (double) p.requests()),
  PICKUPS(p -> (double) p.pickups()),
  COMPLETIONS(p -> (double) p.completions()),
  FARE_SUM_CENTS(p -> (double) p.fareSumCents()),
  MEAN_FARE_CENTS(p -> p.meanFareCents() == null ? null : (double) p.meanFareCents()),
  DEMAND_SUPPLY_PROXY_RATIO(Point::demandSupplyProxyRatio),
  WAIT_P50_S(p -> p.waitP50S() == null ? null : (double) p.waitP50S()),
  WAIT_P90_S(p -> p.waitP90S() == null ? null : (double) p.waitP90S());

  private final Function<Point, Double> value;

  Metric(Function<Point, Double> value) {
    this.value = value;
  }

  /** The metric's value in the point; null where the store has none (e.g. no completions). */
  public Double of(Point p) {
    return value.apply(p);
  }

  public static Metric of(String column) {
    try {
      return valueOf(column.toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw ApiException.badRequest("invalid-metric", "Unknown metric '" + column + "'.");
    }
  }
}
