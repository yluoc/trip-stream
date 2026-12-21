package tripstream.flink;

import java.time.Duration;
import java.util.Map;
import org.apache.flink.util.ParameterTool;

/**
 * Connection settings. Defaults are the docker-compose service addresses, as seen from inside the
 * compose network.
 */
public record JobSettings(
    String bootstrapServers,
    String registryUrl,
    String topic,
    String groupId,
    Map<String, String> catalog,
    Duration checkpointInterval,
    boolean bounded,
    String cassandraContactPoint,
    String cassandraDatacenter,
    String redisUri,
    Duration redisTtl) {

  /**
   * A zone's Redis key expires this long (wall time) after its last write, so a stalled pipeline
   * shows as missing data rather than an old window that looks current. Three windows at 1x replay
   * speed; a quiet zone with no window for that long also reads as missing, which is true.
   */
  static final Duration REDIS_TTL = Duration.ofMinutes(15);

  static JobSettings fromArgs(String[] args) {
    ParameterTool p = ParameterTool.fromArgs(args);
    return new JobSettings(
        p.get("bootstrap-servers", "redpanda:9092"),
        p.get("registry-url", "http://redpanda:8081"),
        p.get("topic", "trip-events"),
        p.get("group-id", "zone-metrics"),
        Catalogs.properties(
            p.get("jdbc-uri", "jdbc:postgresql://postgres:5432/iceberg_catalog"),
            p.get("jdbc-user", "tripstream"),
            p.get("jdbc-password", "tripstream"),
            p.get("s3-endpoint", "http://minio:9000"),
            p.get("s3-access-key", "minioadmin"),
            p.get("s3-secret-key", "minioadmin")),
        Duration.ofSeconds(p.getLong("checkpoint-interval-s", 60)),
        false,
        p.get("cassandra", "cassandra:9042"),
        p.get("cassandra-datacenter", "datacenter1"),
        p.get("redis", "redis://redis:6379"),
        Duration.ofSeconds(p.getLong("redis-ttl-s", REDIS_TTL.toSeconds())));
  }
}
