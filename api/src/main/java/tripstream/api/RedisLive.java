package tripstream.api;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

/**
 * Reads the {@code zone:<id>:latest} hashes the stream writes (ServingStores): every zone of a
 * request in one script call, so one round trip however many zones.
 */
@Component
public class RedisLive {
  @SuppressWarnings("rawtypes")
  private static final RedisScript<List> HGETALL_MANY =
      RedisScript.of(
          """
          local out = {}
          for i, k in ipairs(KEYS) do out[i] = redis.call('HGETALL', k) end
          return out
          """,
          List.class);

  private final StringRedisTemplate redis;
  private final Dependencies deps;

  public RedisLive(StringRedisTemplate redis, Dependencies deps) {
    this.redis = redis;
    this.deps = deps;
  }

  /** The zones that have a live hash. Throws if Redis can't be reached in time. */
  public Map<Integer, Point> latest(List<Integer> zones) {
    List<String> keys = zones.stream().map(z -> "zone:" + z + ":latest").toList();
    List<?> hashes = deps.time("redis", "latest", () -> redis.execute(HGETALL_MANY, keys));
    Map<Integer, Point> out = new HashMap<>();
    for (int i = 0; i < zones.size(); i++) {
      List<?> flat = hashes == null ? List.of() : (List<?>) hashes.get(i);
      if (!flat.isEmpty()) {
        Map<String, String> h = new HashMap<>();
        for (int j = 0; j + 1 < flat.size(); j += 2) {
          h.put(flat.get(j).toString(), flat.get(j + 1).toString());
        }
        out.put(zones.get(i), point(h));
      }
    }
    return out;
  }

  private static Point point(Map<String, String> h) {
    return new Point(
        Integer.parseInt(h.get("zone_id")),
        Instant.ofEpochMilli(Long.parseLong(h.get("window_start"))),
        Instant.ofEpochMilli(Long.parseLong(h.get("window_end"))),
        Long.parseLong(h.get("requests")),
        Long.parseLong(h.get("pickups")),
        integer(h.get("wait_p50_s")),
        integer(h.get("wait_p90_s")),
        Long.parseLong(h.get("completions")),
        h.containsKey("demand_supply_proxy_ratio")
            ? Double.parseDouble(h.get("demand_supply_proxy_ratio"))
            : null,
        Long.parseLong(h.get("fare_sum_cents")),
        longOrNull(h.get("mean_fare_cents")),
        longOrNull(h.get("tips_sum_cents")));
  }

  private static Integer integer(String s) {
    return s == null ? null : Integer.valueOf(s);
  }

  private static Long longOrNull(String s) {
    return s == null ? null : Long.valueOf(s);
  }
}
