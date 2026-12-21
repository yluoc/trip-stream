package tripstream.api;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Live windows from Redis, else the newest Cassandra window, marked as a fallback. Counts lookups
 * by source as {@code tripstream_live_lookups_total} (source, fallback_reason).
 */
@Service
public class LiveService {
  private static final Logger log = LoggerFactory.getLogger(LiveService.class);

  private final RedisLive redis;
  private final CassandraStore cassandra;
  private final Map<String, Counter> lookups = new HashMap<>();

  /**
   * Where the stream is: the newest window end Redis has shown, else the wall clock. The fallback
   * reads Cassandra's partitions for that day and the one before (a replay's stream time is not the
   * wall clock; a key missing for longer than a day has no "live" value worth showing).
   */
  private final AtomicReference<Instant> streamTime = new AtomicReference<>();

  public LiveService(RedisLive redis, CassandraStore cassandra, MeterRegistry registry) {
    this.redis = redis;
    this.cassandra = cassandra;
    for (Live.Source s : Live.Source.values()) {
      for (String reason : reasons(s)) {
        lookups.put(
            s + "/" + reason,
            Counter.builder("tripstream.live.lookups")
                .description("Live lookups by where the answer came from.")
                .tags("source", s.name().toLowerCase(), "fallback_reason", reason)
                .register(registry));
      }
    }
  }

  private static List<String> reasons(Live.Source s) {
    if (s == Live.Source.REDIS) {
      return List.of("none");
    }
    List<String> r = new ArrayList<>();
    for (Live.FallbackReason f : Live.FallbackReason.values()) {
      r.add(f.name().toLowerCase());
    }
    return r;
  }

  /**
   * Each zone's live window; zones with nothing in Redis or the last two Cassandra days are absent.
   */
  public Map<Integer, Live> live(List<Integer> zones) {
    Map<Integer, Live> out = new HashMap<>();
    Map<Live.FallbackReason, List<Integer>> fallback = new EnumMap<>(Live.FallbackReason.class);
    try {
      Map<Integer, Point> fromRedis = redis.latest(zones);
      for (int z : zones) {
        Point p = fromRedis.get(z);
        if (p == null) {
          fallback.computeIfAbsent(Live.FallbackReason.NOT_IN_REDIS, k -> new ArrayList<>()).add(z);
        } else {
          streamTime.accumulateAndGet(p.windowEnd(), LiveService::max);
          out.put(z, new Live(z, Live.Source.REDIS, true, null, p));
          count(Live.Source.REDIS, "none");
        }
      }
    } catch (RuntimeException e) {
      log.warn("redis unavailable, falling back to cassandra: {}", e.toString());
      fallback.put(Live.FallbackReason.REDIS_UNAVAILABLE, zones);
    }
    Instant t = streamTime.get();
    LocalDate day = (t == null ? Instant.now() : t).atOffset(ZoneOffset.UTC).toLocalDate();
    fallback.forEach(
        (reason, zs) -> {
          Map<Integer, Point> newest = cassandra.newest(zs, day);
          for (int z : zs) {
            Point p = newest.get(z);
            if (p != null) {
              out.put(z, new Live(z, Live.Source.CASSANDRA, false, reason, p));
            }
            count(Live.Source.CASSANDRA, reason.name().toLowerCase());
          }
        });
    return out;
  }

  private void count(Live.Source s, String reason) {
    lookups.get(s + "/" + reason).increment();
  }

  private static Instant max(Instant a, Instant b) {
    return a == null || b.isAfter(a) ? b : a;
  }
}
