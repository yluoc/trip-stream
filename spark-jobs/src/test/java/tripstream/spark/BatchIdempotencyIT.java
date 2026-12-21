package tripstream.spark;

import static org.assertj.core.api.Assertions.assertThat;

import com.datastax.oss.driver.api.core.CqlSession;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.cassandra.CassandraContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tripstream.tables.IcebergMigrate;
import tripstream.tables.ServingStores;
import tripstream.tables.Tables;

/**
 * Every batch job run twice leaves the same data, and its second run replaces rather than adds to
 * the first: bootstrap of the fixture, then rebuild_day, rollups and the Cassandra publish of its
 * day. Containers are the images docker-compose.yml pins.
 */
@Tag("integration")
class BatchIdempotencyIT {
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

  static final Path FIXTURE = Path.of("../producer/internal/tlc/testdata/fixture.parquet");
  static final LocalDate DAY = LocalDate.parse("2025-01-15");

  static Settings settings;
  static SparkSession spark;

  @BeforeAll
  static void start() throws Exception {
    List.of(POSTGRES, MINIO, CASSANDRA).parallelStream().forEach(GenericContainer::start);
    try (Connection c =
            DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Statement st = c.createStatement()) {
      st.execute("CREATE DATABASE tripstream");
    }
    String pgUrl = POSTGRES.getJdbcUrl().replace("/iceberg_catalog", "/tripstream");
    try (Connection c =
            DriverManager.getConnection(pgUrl, POSTGRES.getUsername(), POSTGRES.getPassword());
        Statement st = c.createStatement()) {
      Migrations.apply(Migrations.POSTGRES, ".sql", sql -> execute(st, sql));
    }
    try (CqlSession s = cassandra(false)) {
      Migrations.apply(Migrations.CASSANDRA, ".cql", s::execute);
    }
    settings =
        Settings.from(
            Map.of(
                "jdbc-uri",
                POSTGRES.getJdbcUrl(),
                "jdbc-user",
                POSTGRES.getUsername(),
                "jdbc-password",
                POSTGRES.getPassword(),
                "s3-endpoint",
                "http://" + MINIO.getHost() + ":" + MINIO.getMappedPort(9000),
                "postgres-url",
                pgUrl,
                "cassandra",
                CASSANDRA.getHost() + ":" + CASSANDRA.getMappedPort(9042)));
    IcebergMigrate.run(settings.catalog());
    spark = LocalSpark.get(settings.catalog());
  }

  private static void execute(Statement st, String sql) {
    try {
      st.execute(sql);
    } catch (java.sql.SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  private static CqlSession cassandra(boolean withKeyspace) {
    var b =
        CqlSession.builder()
            .addContactPoint(CASSANDRA.getContactPoint())
            .withLocalDatacenter(CASSANDRA.getLocalDatacenter());
    return withKeyspace ? b.withKeyspace(ServingStores.KEYSPACE).build() : b.build();
  }

  private static List<String> rows(TableIdentifier id) {
    return spark.table(Sessions.name(id)).collectAsList().stream()
        .map(Row::toString)
        .sorted()
        .toList();
  }

  private static Snapshot current(TableIdentifier id) throws Exception {
    Table t = Spark3Util.loadIcebergTable(spark, Sessions.name(id));
    t.refresh();
    return t.currentSnapshot();
  }

  private static List<String> cassandraRows() {
    try (CqlSession s = cassandra(true)) {
      return java.util.stream.Stream.concat(
              s.execute("SELECT * FROM zone_metrics_by_zone").all().stream(),
              s.execute("SELECT * FROM zone_metrics_by_window").all().stream())
          .map(r -> r.getFormattedContents())
          .sorted()
          .collect(Collectors.toList());
    }
  }

  @Test
  void everyJobTwiceLeavesTheSameData() throws Exception {
    Bootstrap.run(spark, List.of(FIXTURE));
    List<String> events = rows(Tables.EVENTS_RAW);
    Bootstrap.run(spark, List.of(FIXTURE));
    assertThat(rows(Tables.EVENTS_RAW)).isEqualTo(events).hasSize(5759);
    assertThat(current(Tables.EVENTS_RAW).operation()).isEqualTo("append");

    RebuildDay.run(spark, settings, DAY);
    long firstRebuild = current(Tables.ZONE_METRICS_5M).snapshotId();
    List<String> metrics = rows(Tables.ZONE_METRICS_5M);
    RebuildDay.run(spark, settings, DAY);
    Snapshot second = current(Tables.ZONE_METRICS_5M);
    assertThat(rows(Tables.ZONE_METRICS_5M)).isEqualTo(metrics).isNotEmpty();
    assertThat(second.operation()).isEqualTo("overwrite");
    assertThat(second.parentId()).isEqualTo(firstRebuild);
    assertThat(second.summary().get("deleted-records"))
        .isEqualTo(second.summary().get("added-records"));
    // The baseline stays the snapshot before the first rebuild: the table had none.
    assertThat(Postgres.baseline(settings, DAY)).contains(java.util.OptionalLong.empty());
    assertThat(ParityCheck.categories(spark, settings, DAY))
        .isEqualTo(Map.of("no_stream_output", (long) metrics.size()));

    Rollups.run(spark, DAY);
    List<String> hourly = rows(Tables.ZONE_METRICS_HOURLY);
    List<String> daily = rows(Tables.ZONE_METRICS_DAILY);
    Rollups.run(spark, DAY);
    assertThat(rows(Tables.ZONE_METRICS_HOURLY)).isEqualTo(hourly).isNotEmpty();
    assertThat(rows(Tables.ZONE_METRICS_DAILY)).isEqualTo(daily).isNotEmpty();
    assertThat(current(Tables.ZONE_METRICS_HOURLY).operation()).isEqualTo("overwrite");

    PublishCassandra.run(spark, settings, DAY);
    List<String> served = cassandraRows();
    PublishCassandra.run(spark, settings, DAY);
    assertThat(cassandraRows()).isEqualTo(served).hasSize(2 * metrics.size());

    // Maintenance changes files, never rows.
    Maintenance.run(spark, DAY);
    assertThat(rows(Tables.EVENTS_RAW)).isEqualTo(events);
    assertThat(rows(Tables.ZONE_METRICS_5M)).isEqualTo(metrics);
  }
}
