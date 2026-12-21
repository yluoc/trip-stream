package tripstream.spark;

import java.io.Serializable;
import java.util.Map;
import tripstream.tables.Catalogs;

/** Connection settings; defaults are the compose service addresses inside the compose network. */
record Settings(
    Map<String, String> catalog,
    String cassandraContactPoint,
    String cassandraDatacenter,
    String postgresUrl,
    String postgresUser,
    String postgresPassword,
    String pushgateway)
    implements Serializable {

  static Settings from(Map<String, String> o) {
    return new Settings(
        Catalogs.fromOptions(o),
        o.getOrDefault("cassandra", "cassandra:9042"),
        o.getOrDefault("cassandra-datacenter", "datacenter1"),
        o.getOrDefault("postgres-url", "jdbc:postgresql://postgres:5432/tripstream"),
        o.getOrDefault("jdbc-user", "tripstream"),
        o.getOrDefault("jdbc-password", "tripstream"),
        o.getOrDefault("pushgateway", "pushgateway:9091"));
  }
}
