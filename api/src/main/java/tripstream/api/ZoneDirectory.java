package tripstream.api;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.http.HttpStatus;

/**
 * Zone metadata, all of it (~265 rows) held in Caffeine as one entry and reloaded in the background
 * every {@code tripstream.zones-refresh}; readers keep the old map while a reload runs, and keep it
 * if the reload fails. A subclass in the bench source set reads Postgres on every call instead.
 */
public class ZoneDirectory {
  private final ZoneRepository repository;
  private final LoadingCache<Boolean, SortedMap<Integer, Zone>> cache;

  public ZoneDirectory(ZoneRepository repository, ApiSettings settings) {
    this.repository = repository;
    this.cache =
        Caffeine.newBuilder().refreshAfterWrite(settings.zonesRefresh()).build(k -> load());
  }

  /**
   * Throws rather than return no zones, so an empty table (before make zones-load) is not cached
   * for a refresh interval, and a refresh that finds the table emptied keeps the old map.
   */
  protected SortedMap<Integer, Zone> load() {
    SortedMap<Integer, Zone> zones =
        repository.all().stream()
            .collect(Collectors.toMap(Zone::id, Function.identity(), (a, b) -> a, TreeMap::new));
    if (zones.isEmpty()) {
      throw new ApiException(
          HttpStatus.SERVICE_UNAVAILABLE,
          "zones-not-loaded",
          "No zone metadata is loaded.",
          Map.of());
    }
    return zones;
  }

  public int size() {
    return all().size();
  }

  protected SortedMap<Integer, Zone> all() {
    return cache.get(Boolean.TRUE);
  }

  public Optional<Zone> get(int id) {
    return Optional.ofNullable(all().get(id));
  }

  /** The zones with these ids that exist, keyed by id. */
  public Map<Integer, Zone> byIds(Collection<Integer> ids) {
    SortedMap<Integer, Zone> all = all();
    Map<Integer, Zone> out = new LinkedHashMap<>();
    for (int id : ids) {
      Zone z = all.get(id);
      if (z != null) {
        out.put(id, z);
      }
    }
    return out;
  }

  /** Up to {@code limit} zones with ids above {@code afterId}, in id order. */
  public List<Zone> page(int afterId, int limit) {
    return all().tailMap(afterId + 1).values().stream().limit(limit).toList();
  }

  public boolean hasAfter(int id) {
    return !all().tailMap(id + 1).isEmpty();
  }
}
