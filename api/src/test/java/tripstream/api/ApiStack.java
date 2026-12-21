package tripstream.api;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.sync.RedisCommands;
import java.io.FileReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.postgresql.PGConnection;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.cassandra.CassandraContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tripstream.tables.ServingStores;

/**
 * Postgres and Cassandra as Testcontainers, started once per test JVM, with the CQL migrations
 * applied as make cassandra-migrate does; each test class brings its own Redis. Rows are written
 * through ServingStores, as the stream and the batch publish write them. Images are the ones
 * docker-compose.yml pins.
 */
final class ApiStack {
  static final PostgreSQLContainer POSTGRES =
      new PostgreSQLContainer("postgres:18.7-alpine").withDatabaseName("zones");
  static final CassandraContainer CASSANDRA =
      new CassandraContainer("cassandra:5.0.9")
          .withEnv("MAX_HEAP_SIZE", "768M")
          .withEnv("HEAP_NEWSIZE", "128M");

  private static boolean started;

  private ApiStack() {}

  static GenericContainer<?> redis() {
    return new GenericContainer<>("redis:8.12.2").withExposedPorts(6379);
  }

  static synchronized void start() throws IOException {
    if (started) {
      return;
    }
    Stream.of(POSTGRES, CASSANDRA).parallel().forEach(GenericContainer::start);
    try (CqlSession s = cassandra(false)) {
      applyCql(s);
    }
    started = true;
  }

  /** Evaluated when the Spring context starts, after the test class's @BeforeAll. */
  static void properties(
      DynamicPropertyRegistry r,
      java.util.function.Supplier<Object> redisHost,
      java.util.function.Supplier<Object> redisPort) {
    r.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    r.add("spring.datasource.username", POSTGRES::getUsername);
    r.add("spring.datasource.password", POSTGRES::getPassword);
    r.add("spring.data.redis.host", redisHost);
    r.add("spring.data.redis.port", redisPort);
    r.add(
        "tripstream.cassandra.contact-point",
        () -> CASSANDRA.getHost() + ":" + CASSANDRA.getMappedPort(9042));
    r.add("tripstream.cassandra.datacenter", CASSANDRA::getLocalDatacenter);
  }

  static CqlSession cassandra(boolean withKeyspace) {
    var b =
        CqlSession.builder()
            .addContactPoint(CASSANDRA.getContactPoint())
            .withLocalDatacenter(CASSANDRA.getLocalDatacenter());
    return withKeyspace ? b.withKeyspace(ServingStores.KEYSPACE).build() : b.build();
  }

  /** cassandra/migrations/*.cql in name order. */
  private static void applyCql(CqlSession s) throws IOException {
    List<Path> files;
    try (Stream<Path> l = Files.list(Path.of("../cassandra/migrations"))) {
      files = l.filter(p -> p.toString().endsWith(".cql")).sorted().toList();
    }
    for (Path f : files) {
      String cql =
          Files.readAllLines(f).stream()
              .filter(line -> !line.strip().startsWith("--"))
              .collect(Collectors.joining("\n"));
      Arrays.stream(cql.split(";"))
          .map(String::strip)
          .filter(x -> !x.isEmpty())
          .forEach(s::execute);
    }
  }

  /**
   * Runs scripts/zones-load.sql as make zones-load does, with the test CSV as its input: psql's
   * {@code \copy} line becomes a COPY through the driver, every other statement runs as written.
   */
  static void loadZones() throws Exception {
    try (Connection c =
            DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Statement st = c.createStatement()) {
      StringBuilder sql = new StringBuilder();
      for (String line : Files.readAllLines(Path.of("../scripts/zones-load.sql"))) {
        if (line.startsWith("\\copy zone_lookup")) {
          try (FileReader csv = new FileReader("src/test/resources/taxi_zone_lookup.csv")) {
            c.unwrap(PGConnection.class)
                .getCopyAPI()
                .copyIn("COPY zone_lookup FROM STDIN WITH (FORMAT csv, HEADER true)", csv);
          }
        } else if (!line.startsWith("--")) {
          sql.append(line).append('\n');
          if (line.strip().endsWith(";")) {
            st.execute(sql.toString());
            sql.setLength(0);
          }
        }
      }
    }
  }

  private static boolean seeded;

  /**
   * Cassandra history on 2025-01-15: zones 161 and 132 have 08:00 to 09:00 (132 busier), zone 1 and
   * placeholder 264 (the busiest) only 08:00, zone 2 23:55 the day before and 00:00. Plus the
   * zones.
   */
  static synchronized void seed() throws Exception {
    if (seeded) {
      return;
    }
    List<Object[]> rows = new java.util.ArrayList<>();
    for (int i = 0; i <= 12; i++) {
      String ws = Instant.parse("2025-01-15T08:00:00Z").plusSeconds(300L * i).toString();
      rows.add(row(161, ws, 10 + i, 5, 5000));
      rows.add(row(132, ws, 20 + i, 5, 9000));
    }
    rows.add(row(1, "2025-01-15T08:00:00Z", 1, 1, 7000));
    rows.add(row(264, "2025-01-15T08:00:00Z", 100, 1, 100));
    rows.add(row(2, "2025-01-14T23:55:00Z", 3, 1, 1000));
    rows.add(row(2, "2025-01-15T00:00:00Z", 4, 1, 1000));
    writeCassandra(rows);
    // The API's own migrations, as at its startup; make zones-load also runs after them.
    org.flywaydb.core.Flyway.configure()
        .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
        .load()
        .migrate();
    loadZones();
    seeded = true;
  }

  /** Zone 161's 09:00 window, as the stream leaves it in Redis. */
  static void seedRedis(String uri) {
    List<Object[]> latest = List.<Object[]>of(row(161, "2025-01-15T09:00:00Z", 22, 5, 5000));
    writeRedis(uri, latest);
  }

  /** A row in ServingStores.columns() order. */
  static Object[] row(int zone, String windowStart, long requests, long completions, long fare) {
    Instant ws = Instant.parse(windowStart);
    return new Object[] {
      zone,
      ws,
      ws.plusSeconds(300),
      requests,
      requests,
      90,
      240,
      completions,
      completions == 0 ? null : (double) requests / completions,
      fare,
      completions == 0 ? null : Math.floorDiv(2 * fare + completions, 2 * completions),
      0L
    };
  }

  /** Both Cassandra tables, with the stream's statements. */
  static void writeCassandra(List<Object[]> rows) {
    try (CqlSession s = cassandra(true)) {
      PreparedStatement byZone = s.prepare(ServingStores.insertByZone());
      PreparedStatement byWindow = s.prepare(ServingStores.insertByWindow());
      for (Object[] r : rows) {
        s.execute(byZone.bind(ServingStores.byZoneValues(r)));
        s.execute(byWindow.bind(r));
      }
    }
  }

  /** Redis's latest hash, with the stream's script. */
  static void writeRedis(String uri, List<Object[]> rows) {
    RedisClient client = RedisClient.create(uri);
    try (var conn = client.connect()) {
      RedisCommands<String, String> redis = conn.sync();
      long version = 1;
      for (Object[] r : rows) {
        redis.eval(
            ServingStores.REDIS_SCRIPT,
            ScriptOutputType.INTEGER,
            new String[] {ServingStores.redisKey((Integer) r[0])},
            ServingStores.redisArgs(r, version++, Duration.ofHours(2)));
      }
    } finally {
      client.shutdown();
    }
  }
}
