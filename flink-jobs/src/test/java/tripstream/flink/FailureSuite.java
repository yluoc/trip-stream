package tripstream.flink;

import static org.assertj.core.api.Assertions.assertThat;

import com.datastax.oss.driver.api.core.CqlSession;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.DockerClient;
import io.lettuce.core.RedisClient;
import java.io.File;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.ComposeContainer;
import org.testcontainers.containers.ContainerState;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * Failure and recovery on the real stack: docker-compose.yml started by Testcontainers, the job
 * submitted to its Flink session cluster, and a real day (2025-01-15, default disorder) replayed by
 * the Go replayer while processes are killed or stopped. After each scenario the job is drained and
 * {@link Invariants#check} must find nothing. Results go to bench/results/failure.txt.
 *
 * <p>Needs the compose host ports free (no {@code make up} stack), data/tlc 2025-01, and the replay
 * binary and job jar that {@code make test-failure} builds.
 */
@Tag("failure")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class FailureSuite {
  private static final String DAY = "2025-01-15";
  private static final Path MONTH = Path.of("../data/tlc/fhvhv_tripdata_2025-01.parquet");
  private static final Path REPLAY = Path.of("build/replay");
  private static final String JOB_JAR = "build/libs/flink-jobs-all.jar";
  private static final Path RESULTS = Path.of("../bench/results/failure.txt");
  private static final String BOOTSTRAP = "localhost:19092";
  private static final String REGISTRY = "http://localhost:18081";
  private static final String FLINK = "http://localhost:8081";
  private static final Duration CHECKPOINT_INTERVAL = Duration.ofSeconds(10);
  private static final Duration OUTAGE = Duration.ofSeconds(60);
  private static final List<String> SERVICES =
      List.of("redpanda", "minio", "postgres", "cassandra", "redis", "jobmanager");

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final HttpClient HTTP = HttpClient.newHttpClient();
  private static final DockerClient DOCKER = DockerClientFactory.instance().client();
  private static final List<String> RESULT_LINES = new ArrayList<>();

  private static ComposeContainer stack;
  private static Map<String, String> catalog;

  @BeforeAll
  static void start() throws Exception {
    assertThat(MONTH).as("make tlc-data MONTHS=2025-01").exists();
    assertThat(REPLAY).as("make test-failure builds the replayer").exists();
    // Regression: a JDBC driver in the job jar broke every later job on the same TaskManager
    // ("No suitable driver") and leaked metaspace on each restart. It lives in docker/flink.
    try (var jar = new java.util.jar.JarFile(JOB_JAR)) {
      assertThat(jar.getEntry("org/postgresql/Driver.class")).as("JDBC driver in job jar").isNull();
    }
    stack = new ComposeContainer(new File("../docker-compose.yml")).withBuild(true);
    for (String s : SERVICES) {
      stack.waitingFor(s, Wait.forHealthcheck().withStartupTimeout(Duration.ofMinutes(5)));
    }
    stack.start();
    catalog =
        Catalogs.properties(
            "jdbc:postgresql://localhost:5432/iceberg_catalog",
            "tripstream",
            "tripstream",
            "http://localhost:9000",
            "minioadmin",
            "minioadmin");
    IcebergMigrate.run(catalog);
    try (CqlSession s = cassandra(false)) {
      CassandraMigrations.apply(s, CassandraMigrations.DIR);
    }
    TopicEvents.register(REGISTRY);
  }

  @AfterAll
  static void stop() throws Exception {
    if (!RESULT_LINES.isEmpty()) {
      Files.writeString(RESULTS, header() + String.join("\n", RESULT_LINES) + "\n");
    }
    if (stack != null) {
      stack.stop();
    }
  }

  @Test
  @Order(1)
  void taskManagerKilledTenTimes() throws Exception {
    Run run = Run.begin("tm-kill", 120);
    Random rnd = new Random(42);
    for (int i = 0; i < 10; i++) {
      sleep(Duration.ofSeconds(5 + rnd.nextInt(16)));
      Instant failed = Instant.now();
      String tm = container("taskmanager");
      DOCKER.killContainerCmd(tm).withSignal("SIGKILL").exec();
      DOCKER.startContainerCmd(tm).exec();
      run.recoveries.add(Duration.between(failed, run.checkpointTriggeredAfter(failed)));
    }
    run.finish("10 TaskManager SIGKILLs, 5-20 s apart");
  }

  @Test
  @Order(2)
  void redpandaRestarted() throws Exception {
    Run run = Run.begin("redpanda-restart", 360);
    sleep(Duration.ofSeconds(60));
    Instant failed = Instant.now();
    DOCKER.restartContainerCmd(container("redpanda")).withTimeout(10).exec();
    Instant back = awaitHealthy("redpanda");
    run.recoveries.add(Duration.between(failed, run.checkpointTriggeredAfter(back)));
    run.finish("Redpanda restarted, down " + seconds(Duration.between(failed, back)));
  }

  @Test
  @Order(3)
  void cassandraDown() throws Exception {
    outage("cassandra", 30);
  }

  @Test
  @Order(4)
  void redisDown() throws Exception {
    outage("redis", 10);
  }

  /**
   * Stops a serving store for OUTAGE. Recovery is measured from the stop to the completion of the
   * first checkpoint triggered once the store is healthy again: checkpoints taken during the outage
   * can complete with the failing writes held as in-flight async state, so they don't show
   * recovery.
   */
  private static void outage(String service, int stopTimeoutS) throws Exception {
    Run run = Run.begin(service + "-down", 360);
    sleep(Duration.ofSeconds(60));
    Instant failed = Instant.now();
    String id = container(service);
    DOCKER.stopContainerCmd(id).withTimeout(stopTimeoutS).exec();
    sleep(OUTAGE);
    DOCKER.startContainerCmd(id).exec();
    Instant back = awaitHealthy(service);
    run.recoveries.add(Duration.between(failed, run.checkpointTriggeredAfter(back)));
    run.finish(
        service
            + " stopped for "
            + OUTAGE.toSeconds()
            + " s, healthy again after "
            + seconds(Duration.between(failed, back)));
  }

  /** One scenario: fresh stores and topic, the job, the replayer and a consumer-lag sampler. */
  private static final class Run {
    final String name;
    final String topic;
    final String group;
    final String jobId;
    final Process replay;
    final Instant started = Instant.now();
    final List<Duration> recoveries = new ArrayList<>();
    final AtomicLong maxLag = new AtomicLong();
    final AtomicLong lag = new AtomicLong(-1);
    final ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
    final Admin admin = TopicEvents.admin(BOOTSTRAP);

    private Run(String name, String topic, String jobId, Process replay) {
      this.name = name;
      this.topic = topic;
      this.group = "zone-metrics-" + name;
      this.jobId = jobId;
      this.replay = replay;
      sampler.scheduleWithFixedDelay(this::sampleLag, 0, 2, TimeUnit.SECONDS);
    }

    static Run begin(String name, int speed) throws Exception {
      String topic = "failure-" + name;
      resetStores();
      TopicEvents.createTopic(BOOTSTRAP, topic, 12);
      String job =
          submit(
              "/jobs/flink-jobs-all.jar",
              "--topic",
              topic,
              "--group-id",
              "zone-metrics-" + name,
              "--checkpoint-interval-s",
              Long.toString(CHECKPOINT_INTERVAL.toSeconds()),
              // Longer than the scenario, so every zone's key must still be there at the end.
              "--redis-ttl-s",
              "7200");
      awaitState(job, "RUNNING");
      Path log = Path.of("build/replay-" + name + ".log");
      Process replay =
          new ProcessBuilder(
                  REPLAY.toString(),
                  "-brokers",
                  BOOTSTRAP,
                  "-registry",
                  REGISTRY,
                  "-topic",
                  topic,
                  "-schema",
                  "../schemas/trip_event.avsc",
                  "-metrics-addr=",
                  "-day",
                  DAY,
                  "-default-disorder",
                  "-speed",
                  Integer.toString(speed),
                  MONTH.toString())
              .redirectErrorStream(true)
              .redirectOutput(log.toFile())
              .start();
      return new Run(name, topic, job, replay);
    }

    private void sampleLag() {
      try {
        Map<TopicPartition, OffsetAndMetadata> committed =
            admin
                .listConsumerGroupOffsets(group)
                .partitionsToOffsetAndMetadata()
                .get(5, TimeUnit.SECONDS);
        Map<TopicPartition, OffsetSpec> latest =
            TopicEvents.partitions(admin, topic).stream()
                .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
        long total = 0;
        for (var e : admin.listOffsets(latest).all().get(5, TimeUnit.SECONDS).entrySet()) {
          OffsetAndMetadata c = committed.get(e.getKey());
          total += e.getValue().offset() - (c == null ? 0 : c.offset());
        }
        lag.set(total);
        maxLag.accumulateAndGet(total, Math::max);
      } catch (Exception e) {
        // Redpanda is down or restarting; the next sample will see the lag it built up.
      }
    }

    /** When the first checkpoint triggered at or after {@code t} completed. */
    Instant checkpointTriggeredAfter(Instant t) throws Exception {
      Instant[] done = new Instant[1];
      await(
          "checkpoint after " + t,
          Duration.ofMinutes(5),
          () -> {
            JsonNode history = get("/jobs/" + jobId + "/checkpoints").path("history");
            for (JsonNode c : history) {
              if (c.path("status").asText().equals("COMPLETED")
                  && c.path("trigger_timestamp").asLong() >= t.toEpochMilli()) {
                Instant ack = Instant.ofEpochMilli(c.path("latest_ack_timestamp").asLong());
                if (done[0] == null || ack.isBefore(done[0])) {
                  done[0] = ack;
                }
              }
            }
            return done[0] != null;
          });
      return done[0];
    }

    /**
     * Waits for the replay to finish and the job to catch up, drains it (stop with savepoint and
     * MAX_WATERMARK, so every window fires and every sink flushes), and checks the invariant.
     */
    void finish(String injected) throws Exception {
      assertThat(replay.waitFor(40, TimeUnit.MINUTES)).as("replay finished").isTrue();
      assertThat(replay.exitValue())
          .as("replay exit code; see build/replay-" + name + ".log")
          .isZero();
      await("consumer lag 0", Duration.ofMinutes(20), () -> lag.get() == 0);
      // numRestarts stays 0 for the region failovers a TaskManager kill causes; restores don't.
      long restarts =
          get("/jobs/" + jobId + "/checkpoints").path("counts").path("restored").asLong();
      exec("flink", "stop", "--drain", "--savepointPath", "s3://flink/savepoints", jobId);
      awaitState(jobId, "FINISHED");
      sampler.shutdownNow();
      admin.close();

      List<TopicEvents.Polled> sent = TopicEvents.read(BOOTSTRAP, REGISTRY, topic);
      List<String> violations;
      try (CqlSession cassandra = cassandra(true)) {
        violations =
            Invariants.check(
                sent,
                new Invariants.Stores(
                    Catalogs.load(catalog),
                    cassandra,
                    RedisClient.create("redis://localhost:6379").connect().sync()));
      }
      RESULT_LINES.add(
          String.format(
              "%-17s records=%d  %s; recovery %s; max consumer lag %d; restores from checkpoint %d;"
                  + " run %s; invariant violations %d",
              name,
              sent.size(),
              injected,
              recoveries.stream().map(FailureSuite::seconds).collect(Collectors.joining(" ")),
              maxLag.get(),
              restarts,
              seconds(Duration.between(started, Instant.now())),
              violations.size()));
      assertThat(violations).isEmpty();
    }
  }

  private static void resetStores() {
    var c = Catalogs.load(catalog);
    for (var id : List.of(Tables.EVENTS_RAW, Tables.EVENTS_LATE, Tables.ZONE_METRICS_5M)) {
      c.dropTable(id, true);
    }
    Tables.ensure(c);
    try (CqlSession s = cassandra(true)) {
      s.execute("TRUNCATE zone_metrics_by_zone");
      s.execute("TRUNCATE zone_metrics_by_window");
    }
    RedisClient.create("redis://localhost:6379").connect().sync().flushall();
  }

  private static CqlSession cassandra(boolean withKeyspace) {
    var b =
        CqlSession.builder()
            .addContactPoint(new InetSocketAddress("localhost", 9042))
            .withLocalDatacenter("datacenter1");
    return withKeyspace ? b.withKeyspace(CassandraUpserts.KEYSPACE).build() : b.build();
  }

  private static String submit(String jar, String... args) throws Exception {
    List<String> cmd =
        new ArrayList<>(
            List.of("flink", "run", "-d", "-c", "tripstream.flink.ZoneMetricsJob", jar));
    cmd.addAll(List.of(args));
    String out = exec(cmd.toArray(String[]::new));
    Matcher m = Pattern.compile("JobID ([0-9a-f]{32})").matcher(out);
    assertThat(m.find()).as(out).isTrue();
    return m.group(1);
  }

  private static String exec(String... cmd) throws Exception {
    var r = jobmanager().execInContainer(cmd);
    assertThat(r.getExitCode()).as(r.getStdout() + r.getStderr()).isZero();
    return r.getStdout();
  }

  private static ContainerState jobmanager() {
    return state("jobmanager");
  }

  private static ContainerState state(String service) {
    return stack
        .getContainerByServiceName(service)
        .or(() -> stack.getContainerByServiceName(service + "-1"))
        .orElseThrow(() -> new IllegalStateException("no container for " + service));
  }

  private static String container(String service) {
    return state(service).getContainerId();
  }

  private static Instant awaitHealthy(String service) throws Exception {
    String id = container(service);
    await(
        service + " healthy",
        Duration.ofMinutes(5),
        () -> {
          var health = DOCKER.inspectContainerCmd(id).exec().getState().getHealth();
          return health != null && "healthy".equals(health.getStatus());
        });
    return Instant.now();
  }

  private static void awaitState(String job, String state) throws Exception {
    await(
        "job " + job + " " + state,
        Duration.ofMinutes(5),
        () -> get("/jobs/" + job).path("state").asText().equals(state));
  }

  private static JsonNode get(String path) {
    try {
      HttpResponse<String> r =
          HTTP.send(
              HttpRequest.newBuilder(URI.create(FLINK + path)).build(),
              HttpResponse.BodyHandlers.ofString());
      return JSON.readTree(r.body());
    } catch (Exception e) {
      return JSON.missingNode();
    }
  }

  @FunctionalInterface
  private interface Check {
    boolean ok() throws Exception;
  }

  /**
   * Polls until {@code check} holds. Fails at once if the TaskManager container has died, which
   * nothing in the suite restarts except the kill scenario's own loop.
   */
  private static void await(String what, Duration timeout, Check check) throws Exception {
    Instant deadline = Instant.now().plus(timeout);
    while (!check.ok()) {
      if (Instant.now().isAfter(deadline)) {
        throw new AssertionError("timed out waiting for " + what);
      }
      if (!Boolean.TRUE.equals(
          DOCKER.inspectContainerCmd(container("taskmanager")).exec().getState().getRunning())) {
        throw new AssertionError("TaskManager is not running while waiting for " + what);
      }
      sleep(Duration.ofSeconds(1));
    }
  }

  private static void sleep(Duration d) throws InterruptedException {
    Thread.sleep(d.toMillis());
  }

  private static String seconds(Duration d) {
    return String.format("%.1fs", d.toMillis() / 1000.0);
  }

  private static String header() {
    Runtime rt = Runtime.getRuntime();
    return "# make test-failure, "
        + Instant.now()
        + "\n# host: "
        + rt.availableProcessors()
        + " CPUs; compose stack as in docker-compose.yml (TaskManager 4 slots, 4096m)\n"
        + "# workload: "
        + DAY
        + " replayed with -default-disorder into a fresh 12-partition topic per scenario;"
        + " checkpoints every "
        + CHECKPOINT_INTERVAL.toSeconds()
        + " s\n"
        + "# recovery: failure to completion of the first checkpoint triggered after it (for"
        + " restarts and outages, after the component was healthy again)\n";
  }
}
