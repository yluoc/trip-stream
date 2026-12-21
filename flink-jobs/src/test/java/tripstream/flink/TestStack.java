package tripstream.flink;

import com.datastax.oss.driver.api.core.CqlSession;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.sync.RedisCommands;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.testcontainers.cassandra.CassandraContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.redpanda.RedpandaContainer;
import tripstream.tables.Catalogs;
import tripstream.tables.IcebergMigrate;
import tripstream.tables.ServingStores;
import tripstream.tables.Tables;

/**
 * The compose services as Testcontainers, started once per test JVM (Ryuk removes them at exit).
 * Images are the ones docker-compose.yml pins.
 */
final class TestStack {
  static final RedpandaContainer REDPANDA = new RedpandaContainer("redpandadata/redpanda:v26.3.2");
  static final PostgreSQLContainer POSTGRES =
      new PostgreSQLContainer("postgres:18.7-alpine").withDatabaseName("iceberg_catalog");
  static final GenericContainer<?> MINIO =
      new GenericContainer<>(
              new ImageFromDockerfile("tripstream/minio:RELEASE.2025-10-15T17-29-55Z", false)
                  .withFileFromPath(".", Path.of("../docker/minio")))
          .withEnv("MINIO_ROOT_USER", "minioadmin")
          .withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
          .withExposedPorts(9000)
          .waitingFor(Wait.forHttp("/minio/health/live").forPort(9000));
  static final CassandraContainer CASSANDRA =
      new CassandraContainer("cassandra:5.0.9")
          .withEnv("MAX_HEAP_SIZE", "768M")
          .withEnv("HEAP_NEWSIZE", "128M");
  static final GenericContainer<?> REDIS =
      new GenericContainer<>("redis:8.12.2").withExposedPorts(6379);

  private static boolean started;

  private TestStack() {}

  static synchronized void start() throws Exception {
    if (started) {
      return;
    }
    List.of(REDPANDA, POSTGRES, MINIO, CASSANDRA, REDIS).parallelStream()
        .forEach(GenericContainer::start);
    try (CqlSession s = cassandraSession(false)) {
      CassandraMigrations.apply(s, CassandraMigrations.DIR);
    }
    started = true;
  }

  static Map<String, String> catalogProps() {
    return Catalogs.properties(
        POSTGRES.getJdbcUrl(),
        POSTGRES.getUsername(),
        POSTGRES.getPassword(),
        "http://" + MINIO.getHost() + ":" + MINIO.getMappedPort(9000),
        "minioadmin",
        "minioadmin");
  }

  static String cassandraContactPoint() {
    return CASSANDRA.getHost() + ":" + CASSANDRA.getMappedPort(9042);
  }

  static String redisUri() {
    return "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379);
  }

  static CqlSession cassandraSession(boolean withKeyspace) {
    var b =
        CqlSession.builder()
            .addContactPoint(CASSANDRA.getContactPoint())
            .withLocalDatacenter(CASSANDRA.getLocalDatacenter());
    return withKeyspace ? b.withKeyspace(ServingStores.KEYSPACE).build() : b.build();
  }

  static RedisCommands<String, String> redis() {
    return RedisClient.create(redisUri()).connect().sync();
  }

  /** Settings for a bounded run on a MiniCluster against these containers. */
  static JobSettings settings(String topic, Duration checkpointInterval) {
    return new JobSettings(
        REDPANDA.getBootstrapServers(),
        REDPANDA.getSchemaRegistryAddress(),
        topic,
        "it-" + topic,
        catalogProps(),
        checkpointInterval,
        true,
        cassandraContactPoint(),
        CASSANDRA.getLocalDatacenter(),
        redisUri(),
        Duration.ofHours(1));
  }

  /** Empties every store the job writes. */
  static void reset() {
    Map<String, String> props = catalogProps();
    IcebergMigrate.createBuckets(props);
    Catalog catalog = Catalogs.load(props);
    for (TableIdentifier id :
        List.of(Tables.EVENTS_RAW, Tables.EVENTS_LATE, Tables.ZONE_METRICS_5M)) {
      catalog.dropTable(id, true);
    }
    Tables.ensure(catalog);
    try (CqlSession s = cassandraSession(true)) {
      s.execute("TRUNCATE zone_metrics_by_zone");
      s.execute("TRUNCATE zone_metrics_by_window");
    }
    redis().flushall();
  }

  static Invariants.Stores stores(CqlSession cassandra) {
    return new Invariants.Stores(Catalogs.load(catalogProps()), cassandra, redis());
  }
}
