package tripstream.api;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import java.time.Instant;
import java.util.List;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** REST, version 1. Errors are RFC 9457 problem details (Problems). */
@RestController
@RequestMapping("/v1")
public class RestApi {
  /** Marks a live response served from Cassandra instead of Redis. */
  public static final String SOURCE_HEADER = "X-Data-Source";

  private final ZoneDirectory zones;
  private final LiveService live;
  private final SeriesService series;
  private final RankingService ranking;

  public RestApi(
      ZoneDirectory zones, LiveService live, SeriesService series, RankingService ranking) {
    this.zones = zones;
    this.live = live;
    this.series = series;
    this.ranking = ranking;
  }

  public record Page<T>(List<T> items, String nextCursor) {}

  @GetMapping("/zones")
  public Page<Zone> zones(
      @RequestParam(defaultValue = "100") @Min(1) @Max(300) int limit,
      @RequestParam(required = false) String cursor) {
    int after = cursor == null ? 0 : (int) position(Cursor.decode("zones", cursor));
    List<Zone> page = zones.page(after, limit);
    int last = page.isEmpty() ? after : page.get(page.size() - 1).id();
    return new Page<>(
        page, zones.hasAfter(last) ? Cursor.encode("zones", Integer.toString(last)) : null);
  }

  @GetMapping("/zones/{id}")
  public Zone zone(@PathVariable int id) {
    return zones.get(id).orElseThrow(() -> SeriesService.unknownZone(id));
  }

  @GetMapping("/zones/{id}/live")
  public ResponseEntity<Live> live(@PathVariable int id) {
    zone(id);
    Live l = live.live(List.of(id)).get(id);
    if (l == null) {
      throw ApiException.notFound(
          "no-live-data",
          "Zone " + id + " has no window in Redis or in Cassandra's last two days.");
    }
    return ResponseEntity.ok()
        .header(SOURCE_HEADER, l.source() == Live.Source.REDIS ? "redis" : "cassandra-fallback")
        .body(l);
  }

  public record Series(
      int zoneId,
      String granularity,
      Instant from,
      Instant to,
      List<Point> items,
      String nextCursor) {}

  @GetMapping("/zones/{id}/metrics")
  public Series metrics(
      @PathVariable int id,
      @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
      @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
      @RequestParam(defaultValue = "5m") String granularity,
      @RequestParam(defaultValue = "288") @Min(1) @Max(2016) int limit,
      @RequestParam(required = false) String cursor) {
    Granularity g = Granularity.of(granularity);
    String kind = "metrics:" + id + ":" + g.label();
    Instant after =
        cursor == null ? null : Instant.ofEpochMilli(position(Cursor.decode(kind, cursor)));
    List<Point> points =
        series.series(id, from, to, g).stream()
            .filter(p -> after == null || p.windowStart().isAfter(after))
            .toList();
    List<Point> page = points.subList(0, Math.min(limit, points.size()));
    String next =
        points.size() > limit
            ? Cursor.encode(
                kind, Long.toString(page.get(page.size() - 1).windowStart().toEpochMilli()))
            : null;
    return new Series(id, g.label(), from, to, page, next);
  }

  public record Ranked(int rank, Zone zone, double value, Point point) {}

  public record Top(Instant windowStart, String metric, List<Ranked> items) {}

  /** At most 50 zones: a bounded list, so no cursor. */
  @GetMapping("/windows/{windowStart}/top")
  public Top top(
      @PathVariable @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant windowStart,
      @RequestParam(defaultValue = "requests") String metric,
      @RequestParam(defaultValue = "10") int limit) {
    Metric m = Metric.of(metric);
    List<RankingService.Ranked> ranked = ranking.top(windowStart, m, limit);
    var meta = zones.byIds(ranked.stream().map(RankingService.Ranked::zoneId).toList());
    return new Top(
        windowStart,
        metric,
        ranked.stream()
            .map(r -> new Ranked(r.rank(), meta.get(r.zoneId()), r.value(), r.point()))
            .toList());
  }

  private static long position(String p) {
    try {
      return Long.parseLong(p);
    } catch (NumberFormatException e) {
      throw ApiException.badRequest("invalid-cursor", "The cursor is not one this list returned.");
    }
  }
}
