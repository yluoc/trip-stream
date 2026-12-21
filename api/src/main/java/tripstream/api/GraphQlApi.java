package tripstream.api;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.BatchMapping;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.graphql.data.method.annotation.SchemaMapping;
import org.springframework.stereotype.Controller;

/**
 * /graphql over the same services as REST. Zone metadata for rankings and every Zone.live in a
 * response are batch-mapped: Spring's DataLoader collects them per request, so a ranking with
 * nested live fields reads Redis once.
 */
@Controller
public class GraphQlApi {
  private final ZoneDirectory zones;
  private final LiveService live;
  private final SeriesService series;
  private final RankingService ranking;

  public GraphQlApi(
      ZoneDirectory zones, LiveService live, SeriesService series, RankingService ranking) {
    this.zones = zones;
    this.live = live;
    this.series = series;
    this.ranking = ranking;
  }

  public record ZoneConnection(List<Zone> nodes, String endCursor, boolean hasNextPage) {}

  @QueryMapping
  public Zone zone(@Argument int id) {
    return zones.get(id).orElse(null);
  }

  @QueryMapping
  public ZoneConnection zones(@Argument int first, @Argument String after) {
    if (first < 1 || first > 300) {
      throw ApiException.badRequest("invalid-limit", "first must be between 1 and 300.");
    }
    int from = 0;
    if (after != null) {
      try {
        from = Integer.parseInt(Cursor.decode("zones", after));
      } catch (NumberFormatException e) {
        throw ApiException.badRequest(
            "invalid-cursor", "The cursor is not one this list returned.");
      }
    }
    List<Zone> page = zones.page(from, first);
    int last = page.isEmpty() ? from : page.get(page.size() - 1).id();
    return new ZoneConnection(
        page,
        page.isEmpty() ? null : Cursor.encode("zones", Integer.toString(last)),
        zones.hasAfter(last));
  }

  @QueryMapping
  public List<RankingService.Ranked> topZones(
      @Argument Instant window, @Argument Metric metric, @Argument int limit) {
    return ranking.top(window, metric, limit);
  }

  @BatchMapping(typeName = "RankedZone", field = "zone")
  public Map<RankingService.Ranked, Zone> rankedZone(List<RankingService.Ranked> ranked) {
    Map<Integer, Zone> meta =
        zones.byIds(ranked.stream().map(RankingService.Ranked::zoneId).toList());
    Map<RankingService.Ranked, Zone> out = new LinkedHashMap<>();
    ranked.forEach(r -> out.put(r, meta.get(r.zoneId())));
    return out;
  }

  @BatchMapping(typeName = "Zone", field = "live")
  public Map<Zone, Live> live(List<Zone> zs) {
    Map<Integer, Live> byId = live.live(zs.stream().map(Zone::id).distinct().toList());
    Map<Zone, Live> out = new LinkedHashMap<>();
    zs.forEach(z -> out.put(z, byId.get(z.id())));
    return out;
  }

  @SchemaMapping(typeName = "Zone", field = "series")
  public List<Point> series(
      Zone zone, @Argument Instant from, @Argument Instant to, @Argument String granularity) {
    return series.series(
        zone.id(),
        from,
        to,
        "HOUR".equals(granularity) ? Granularity.HOUR : Granularity.FIVE_MINUTES);
  }
}
