package tripstream.api;

import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class ZoneRepository {
  private final JdbcClient jdbc;
  private final Dependencies deps;

  public ZoneRepository(JdbcClient jdbc, Dependencies deps) {
    this.jdbc = jdbc;
    this.deps = deps;
  }

  public List<Zone> all() {
    return deps.time(
        "postgres",
        "zones_all",
        () ->
            jdbc.sql("SELECT id, borough, name, service_zone, placeholder FROM zones ORDER BY id")
                .query(
                    (rs, i) ->
                        new Zone(
                            rs.getInt("id"),
                            rs.getString("borough"),
                            rs.getString("name"),
                            rs.getString("service_zone"),
                            rs.getBoolean("placeholder")))
                .list());
  }
}
