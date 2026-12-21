package tripstream.flink;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.redpanda.RedpandaContainer;
import tripstream.events.TripEvent;

/**
 * Replays the fixture exactly as the Go replayer sends it with the default disorder profile
 * (producer/internal/tlc/testdata/events.disordered.jsonl, duplicates and late events included),
 * runs the job to completion on a MiniCluster, and compares Iceberg with the batch reference.
 */
@Tag("integration")
class ZoneMetricsJobIT {
  private static final RedpandaContainer REDPANDA =
      new RedpandaContainer("redpandadata/redpanda:v26.3.2");
  private static final PostgreSQLContainer POSTGRES =
      new PostgreSQLContainer("postgres:18.7-alpine").withDatabaseName("iceberg_catalog");
  private static final GenericContainer<?> MINIO =
      new GenericContainer<>(
              new ImageFromDockerfile("tripstream/minio:RELEASE.2025-10-15T17-29-55Z", false)
                  .withFileFromPath(".", Path.of("../docker/minio")))
          .withEnv("MINIO_ROOT_USER", "minioadmin")
          .withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
          .withExposedPorts(9000)
          .waitingFor(Wait.forHttp("/minio/health/live").forPort(9000));

  private static final long BOUND = Watermarks.OUT_OF_ORDERNESS.toMillis();
  private static final long LATENESS = ZoneWindows.ALLOWED_LATENESS.toMillis();
  private static final long WINDOW = ZoneWindows.SIZE.toMillis();

  private static Map<String, String> catalogProps;

  @BeforeAll
  static void start() {
    REDPANDA.start();
    POSTGRES.start();
    MINIO.start();
    catalogProps =
        Catalogs.properties(
            POSTGRES.getJdbcUrl(),
            POSTGRES.getUsername(),
            POSTGRES.getPassword(),
            "http://" + MINIO.getHost() + ":" + MINIO.getMappedPort(9000),
            "minioadmin",
            "minioadmin");
  }

  @AfterAll
  static void stop() {
    MINIO.stop();
    POSTGRES.stop();
    REDPANDA.stop();
  }

  @ParameterizedTest(name = "{0} partitions, parallelism {1}")
  @CsvSource({"1, 1", "12, 2"})
  void icebergMatchesReference(int partitions, int parallelism, @TempDir Path checkpoints)
      throws Exception {
    List<TripEvent> sent = TestEvents.readJsonl("events.disordered.jsonl");
    String topic = "trip-events-p" + partitions;
    createTopic(topic, partitions);
    produce(topic, sent);
    freshTables();

    Configuration conf = ZoneMetricsJob.jobConfig();
    conf.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpoints.toUri().toString());
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
    env.setParallelism(parallelism);
    ZoneMetricsJob.build(
        env,
        new JobSettings(
            REDPANDA.getBootstrapServers(),
            REDPANDA.getSchemaRegistryAddress(),
            topic,
            "it-" + topic,
            catalogProps,
            Duration.ofSeconds(1),
            true));
    env.execute("zone-metrics-it");

    Catalog catalog = Catalogs.load(catalogProps);
    List<Record> lateRows = read(catalog, Tables.EVENTS_LATE);
    Set<String> late = ids(lateRows);
    assertThat(late).hasSize(lateRows.size());

    // Every event the job called too late really was: at least BOUND + LATENESS behind the
    // newest event sent before it. The watermark can only be lower than that, never higher.
    Map<String, Long> behind = behindAtSend(sent);
    assertThat(late)
        .allSatisfy(id -> assertThat(behind.get(id)).isGreaterThanOrEqualTo(BOUND + LATENESS));

    if (partitions == 1) {
      // One split, one channel: the watermark sequence is a pure function of send order, so
      // exactly which events are too late is predictable. With many partitions it is not: the
      // combined watermark is the slowest partition's, and a test-sized topic is read in a few
      // large per-partition fetches, so injected late events usually arrive before the slowest
      // partition has moved on and count as on time.
      Set<String> predicted = predictTooLate(sent);
      assertThat(predicted).isNotEmpty();
      assertThat(late).isEqualTo(predicted);
    }

    List<TripEvent> onTime = sent.stream().filter(e -> !late.contains(e.getEventId())).toList();
    List<String> expected =
        ReferenceZoneMetrics.compute(onTime).stream().map(ZoneMetricsJobIT::key).toList();
    List<Record> metricRows = read(catalog, Tables.ZONE_METRICS_5M);
    List<String> actual = metricRows.stream().map(ZoneMetricsJobIT::key).sorted().toList();
    assertThat(actual).hasSizeGreaterThan(1000).doesNotHaveDuplicates();
    assertThat(actual).containsExactlyElementsOf(expected.stream().sorted().toList());

    List<Record> raw = read(catalog, Tables.EVENTS_RAW);
    Set<String> distinct = sent.stream().map(TripEvent::getEventId).collect(Collectors.toSet());
    assertThat(raw).hasSize(distinct.size());
    assertThat(ids(raw)).isEqualTo(distinct);
  }

  /** For each event (first copy), how far its event_time trailed the newest one sent before it. */
  private static Map<String, Long> behindAtSend(List<TripEvent> sent) {
    Map<String, Long> behind = new HashMap<>();
    long max = Long.MIN_VALUE;
    for (TripEvent e : sent) {
      long ts = e.getEventTime().toEpochMilli();
      behind.putIfAbsent(e.getEventId(), max == Long.MIN_VALUE ? 0 : Math.max(0, max - ts));
      max = Math.max(max, ts);
    }
    return behind;
  }

  /**
   * Mirrors the job on one split: the watermark after a record is max(event_time) − BOUND − 1
   * (Watermarks.Advancing), dedupe keeps first copies, and a window is past its allowed lateness
   * once end − 1 + LATENESS <= watermark (Flink's WindowOperator.isWindowLate).
   */
  private static Set<String> predictTooLate(List<TripEvent> sent) {
    Set<String> seen = new HashSet<>();
    Set<String> late = new LinkedHashSet<>();
    long wm = Long.MIN_VALUE;
    for (TripEvent e : sent) {
      long ts = e.getEventTime().toEpochMilli();
      if (seen.add(e.getEventId()) && ZoneMetrics.contributes(e)) {
        long end = ts - Math.floorMod(ts, WINDOW) + WINDOW;
        if (end - 1 + LATENESS <= wm) {
          late.add(e.getEventId());
        }
      }
      wm = Math.max(wm, ts - BOUND - 1);
    }
    return late;
  }

  private static String key(ZoneMetrics.Row r) {
    return String.join(
        "|",
        String.valueOf(r.zoneId()),
        r.windowStart().toString(),
        r.windowEnd().toString(),
        String.valueOf(r.requests()),
        String.valueOf(r.pickups()),
        String.valueOf(r.waitP50S()),
        String.valueOf(r.waitP90S()),
        String.valueOf(r.completions()),
        String.valueOf(r.demandSupplyProxyRatio()),
        String.valueOf(r.fareSumCents()),
        String.valueOf(r.meanFareCents()));
  }

  private static String key(Record r) {
    return key(
        new ZoneMetrics.Row(
            (Integer) r.getField("zone_id"),
            instant(r.getField("window_start")),
            instant(r.getField("window_end")),
            (Long) r.getField("requests"),
            (Long) r.getField("pickups"),
            (Integer) r.getField("wait_p50_s"),
            (Integer) r.getField("wait_p90_s"),
            (Long) r.getField("completions"),
            (Double) r.getField("demand_supply_proxy_ratio"),
            (Long) r.getField("fare_sum_cents"),
            (Long) r.getField("mean_fare_cents")));
  }

  private static Instant instant(Object o) {
    return ((OffsetDateTime) o).toInstant();
  }

  private static Set<String> ids(List<Record> rows) {
    return rows.stream().map(r -> (String) r.getField("event_id")).collect(Collectors.toSet());
  }

  private static List<Record> read(Catalog catalog, TableIdentifier id) throws Exception {
    try (CloseableIterable<Record> it = IcebergGenerics.read(catalog.loadTable(id)).build()) {
      return StreamSupport.stream(it.spliterator(), false)
          .collect(Collectors.toCollection(ArrayList::new));
    }
  }

  private static void freshTables() {
    IcebergMigrate.createBuckets(catalogProps);
    Catalog catalog = Catalogs.load(catalogProps);
    for (TableIdentifier id :
        List.of(Tables.EVENTS_RAW, Tables.EVENTS_LATE, Tables.ZONE_METRICS_5M)) {
      catalog.dropTable(id, true);
    }
    Tables.ensure(catalog);
  }

  private static void createTopic(String topic, int partitions) throws Exception {
    Properties p = new Properties();
    p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, REDPANDA.getBootstrapServers());
    try (Admin admin = Admin.create(p)) {
      admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
    }
  }

  /**
   * Registers the schema and sends records in file order, keyed by trip_id, as the replayer does.
   */
  private static void produce(String topic, List<TripEvent> events) throws Exception {
    int schemaId = register(Files.readString(Path.of("../schemas/trip_event.avsc")));
    Properties p = new Properties();
    p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, REDPANDA.getBootstrapServers());
    p.put(ProducerConfig.ACKS_CONFIG, "all");
    p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
    SpecificDatumWriter<TripEvent> writer = new SpecificDatumWriter<>(TripEvent.class);
    try (var producer =
        new KafkaProducer<>(p, new ByteArraySerializer(), new ByteArraySerializer())) {
      for (TripEvent e : events) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(0);
        out.write(ByteBuffer.allocate(4).putInt(schemaId).array());
        BinaryEncoder enc = EncoderFactory.get().directBinaryEncoder(out, null);
        writer.write(e, enc);
        enc.flush();
        producer.send(new ProducerRecord<>(topic, e.getTripId().getBytes(), out.toByteArray()));
      }
      producer.flush();
    }
  }

  private static int register(String schema) throws Exception {
    String body =
        "{\"schema\":"
            + new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(schema)
            + "}";
    HttpResponse<String> r =
        HttpClient.newHttpClient()
            .send(
                HttpRequest.newBuilder(
                        URI.create(
                            REDPANDA.getSchemaRegistryAddress()
                                + "/subjects/trip-events-value/versions"))
                    .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
    assertThat(r.statusCode()).as(r.body()).isEqualTo(200);
    return new com.fasterxml.jackson.databind.ObjectMapper().readTree(r.body()).get("id").asInt();
  }
}
