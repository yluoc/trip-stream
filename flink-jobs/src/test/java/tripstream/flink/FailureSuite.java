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
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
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
import tripstream.events.TripCompleted;
import tripstream.tables.Catalogs;
import tripstream.tables.IcebergMigrate;
import tripstream.tables.ServingStores;
import tripstream.tables.Tables;

/**
 * Failure and recovery on the real stack: docker-compose.yml started by Testcontainers, the job
 * submitted to its Flink session cluster, and a real day (2025-01-15, default disorder) replayed by
 * the Go replayer while processes are killed or stopped. After each scenario the job is drained and
 * {@link Invariants#check} must find nothing. Results go to build/failure.txt.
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

  /** Built by make test-failure from UPGRADE_FROM; build/libs is /jobs in the Flink containers. */
  private static final Path OLD_JOB_JAR = Path.of("build/libs/upgrade-from.jar");

  /** The UPGRADE_FROM replayer and the event schema it writes. */
  private static final Path OLD_REPLAY = Path.of("build/replay-upgrade-from");

  private static final Path OLD_SCHEMA = Path.of("build/upgrade-from/schemas/trip_event.avsc");

  /** Slices of DAY cut by make test-failure, named by their local start hour. */
  private static final Path EVOLUTION = Path.of("build/evolution");

  private static final Path SPARK_JAR = Path.of("../spark-jobs/build/libs/spark-jobs-all.jar");

  private static final Path RESULTS = Path.of("../build/failure.txt");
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
  private static Run current;
  private static Map<String, String> catalog;

  @BeforeAll
  static void start() throws Exception {
    assertThat(MONTH).as("make tlc-data MONTHS=2025-01").exists();
    assertThat(REPLAY).as("make test-failure builds the replayer").exists();
    assertThat(OLD_JOB_JAR).as("make test-failure builds the UPGRADE_FROM jar").exists();
    assertThat(OLD_REPLAY).as("make test-failure builds the UPGRADE_FROM replayer").exists();
    assertThat(EVOLUTION.resolve("12.parquet")).as("make test-failure cuts the slices").exists();
    assertThat(SPARK_JAR).as("make spark-jar").exists();
    // Regression: from the job jar, the JDBC driver broke every later job on the TaskManager
    // ("No suitable driver"), and Hadoop's and the AWS SDK's static threads pinned each job's
    // classes until metaspace ran out after four submissions. They live in docker/flink.
    try (var jar = new java.util.jar.JarFile(JOB_JAR)) {
      assertThat(
              jar.stream()
                  .map(java.util.jar.JarEntry::getName)
                  .filter(
                      n ->
                          n.startsWith("org/postgresql/")
                              || n.startsWith("org/apache/hadoop/")
                              || n.startsWith("org/apache/iceberg/")
                              || n.startsWith("software/amazon/awssdk/"))
                  .findFirst())
          .as("library that belongs in the image's lib/")
          .isEmpty();
    }
    // The streaming stack, and spark-master only as a place to run the bootstrap job in local
    // mode; Airflow is not under test here.
    stack =
        new ComposeContainer(new File("../docker-compose.yml"))
            .withServices(
                Stream.concat(SERVICES.stream(), Stream.of("taskmanager", "spark-master"))
                    .toArray(String[]::new))
            .withBuild(true);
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
    TopicEvents.register(REGISTRY, TopicEvents.SCHEMA);
  }

  @AfterAll
  static void stop() throws Exception {
    if (!RESULT_LINES.isEmpty()) {
      // make test-failure SCENARIO=... runs one scenario; keep the others' latest lines.
      Map<String, String> byScenario = new java.util.TreeMap<>();
      if (Files.exists(RESULTS)) {
        Files.readAllLines(RESULTS).stream()
            .filter(l -> !l.startsWith("#") && !l.isBlank())
            .forEach(l -> byScenario.put(l.split(" ")[0], l));
      }
      RESULT_LINES.forEach(l -> byScenario.put(l.split(" ")[0], l));
      Files.createDirectories(RESULTS.getParent());
      Files.writeString(RESULTS, header() + String.join("\n", byScenario.values()) + "\n");
    }
    if (stack != null) {
      stack.stop();
    }
  }

  /**
   * A scenario that fails leaves its job and replayer running; without this the next scenario's job
   * waits for slots while the stale one writes into the tables it just reset.
   */
  @AfterEach
  void stopLeftovers() throws Exception {
    if (current != null) {
      if (current.replay != null) {
        current.replay.destroyForcibly();
      }
      current.sampler.shutdownNow();
      current.admin.close();
      current = null;
    }
    for (JsonNode j : get("/jobs").path("jobs")) {
      if (!List.of("FINISHED", "CANCELED", "FAILED").contains(j.path("status").asText())) {
        exec("flink", "cancel", j.path("id").asText());
      }
    }
  }

  /**
   * Regression: after a broker restart the Kafka 4 consumer rebootstrapped, opened a fetch session
   * by topic name and then fetched by topic id, and Redpanda returned nothing for that session's
   * partitions, forever (redpanda-restart stalled on 3 of 12 partitions). Consumes with the job's
   * consumer properties through several restarts; every partition must keep moving.
   */
  @Test
  @Order(0)
  void consumerKeepsFetchingAcrossBrokerRestarts() throws Exception {
    String topic = "failure-consumer-restart";
    TopicEvents.createTopic(BOOTSTRAP, topic, 12);
    List<TopicPartition> partitions =
        java.util.stream.IntStream.range(0, 12)
            .mapToObj(p -> new TopicPartition(topic, p))
            .toList();
    Properties pp = new Properties();
    pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
    pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    Properties cp = new Properties();
    cp.putAll(ZoneMetricsJob.CONSUMER_PROPERTIES);
    cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
    cp.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    ScheduledExecutorService load = Executors.newSingleThreadScheduledExecutor();
    try (var producer = new KafkaProducer<byte[], byte[]>(pp);
        var consumer = new KafkaConsumer<byte[], byte[]>(cp)) {
      load.scheduleAtFixedRate(
          () ->
              partitions.forEach(
                  tp ->
                      producer.send(
                          new ProducerRecord<>(topic, tp.partition(), null, new byte[64]))),
          0,
          20,
          TimeUnit.MILLISECONDS);
      consumer.assign(partitions);
      consumer.seekToBeginning(partitions);
      String id = container("redpanda");
      for (int i = 1; i <= 4; i++) {
        // Keep polling through the restart: the stall needs the consumer to reconnect while the
        // broker comes back.
        var restart =
            CompletableFuture.runAsync(() -> DOCKER.restartContainerCmd(id).withTimeout(10).exec());
        Instant deadline = Instant.now().plus(Duration.ofMinutes(5));
        while (!restart.isDone() || !healthy(id)) {
          assertThat(Instant.now()).as("redpanda healthy after restart " + i).isBefore(deadline);
          consumer.poll(Duration.ofMillis(100));
        }
        restart.join();
        Map<TopicPartition, Long> from = new java.util.HashMap<>();
        partitions.forEach(tp -> from.put(tp, consumer.position(tp)));
        deadline = Instant.now().plus(Duration.ofSeconds(60));
        List<TopicPartition> stuck = partitions;
        while (!stuck.isEmpty() && Instant.now().isBefore(deadline)) {
          consumer.poll(Duration.ofMillis(100));
          stuck = partitions.stream().filter(tp -> consumer.position(tp) <= from.get(tp)).toList();
        }
        assertThat(stuck).as("partitions not fetched after restart " + i).isEmpty();
      }
    } finally {
      load.shutdownNow();
    }
  }

  @Test
  @Order(1)
  void taskManagerKilledTenTimes() throws Exception {
    Run run = Run.begin("tm-kill", 120, "/jobs/flink-jobs-all.jar");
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
    Run run = Run.begin("redpanda-restart", 360, "/jobs/flink-jobs-all.jar");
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
   * The schema-evolution procedure in DESIGN.md, through a savepoint upgrade from the previous
   * release (UPGRADE_FROM), which predates TripCompleted.shared_request. Four slices of the day are
   * replayed, alternating the old and new replayers: A (old events, old job), B (new events, old
   * job, which must keep running and drop the field), then events_raw gains the column by migration
   * while the old job runs, the job is stopped with a savepoint and the new one started from it, C
   * (old events, new job: null) and D (new events, new job: set). Then the bootstrap job backfills
   * A's history from its file, and A's completions must carry the flag.
   */
  @Test
  @Order(5)
  void schemaEvolutionThroughSavepoint() throws Exception {
    Run run = Run.begin("schema-evolution", "/jobs/upgrade-from.jar", "shared_request");
    TopicEvents.register(REGISTRY, OLD_SCHEMA);
    List<Map<Integer, Long>> phaseEnds = new ArrayList<>();
    run.replay(OLD_REPLAY, OLD_SCHEMA, EVOLUTION.resolve("06.parquet"));
    phaseEnds.add(endOffsets(run.topic));
    run.replay(REPLAY, TopicEvents.SCHEMA, EVOLUTION.resolve("08.parquet"));
    phaseEnds.add(endOffsets(run.topic));
    await("old job caught up with new events", Duration.ofMinutes(5), () -> run.lag.get() == 0);
    awaitState(run.jobId, "RUNNING");

    IcebergMigrate.run(catalog);
    sleep(CHECKPOINT_INTERVAL.multipliedBy(2));
    awaitState(run.jobId, "RUNNING");
    Instant stopped = Instant.now();
    String out = exec("flink", "stop", "--savepointPath", "s3://flink/savepoints", run.jobId);
    Matcher m = Pattern.compile("Savepoint completed\\. Path: (\\S+)").matcher(out);
    assertThat(m.find()).as(out).isTrue();
    awaitState(run.jobId, "FINISHED");
    run.jobId = submit("/jobs/flink-jobs-all.jar", m.group(1), run.jobArgs);
    awaitState(run.jobId, "RUNNING");
    run.recoveries.add(Duration.between(stopped, run.checkpointTriggeredAfter(Instant.now())));

    run.replay(OLD_REPLAY, OLD_SCHEMA, EVOLUTION.resolve("10.parquet"));
    phaseEnds.add(endOffsets(run.topic));
    run.replay(REPLAY, TopicEvents.SCHEMA, EVOLUTION.resolve("12.parquet"));
    phaseEnds.add(endOffsets(run.topic));
    List<TopicEvents.Polled> sent =
        run.finish("old and new events across a savepoint upgrade that adds shared_request");

    // Phase of each completion, by the end offsets after each phase's replay.
    Map<String, Integer> phaseOf = new java.util.HashMap<>();
    for (TopicEvents.Polled p : sent) {
      if (p.event().getPayload() instanceof TripCompleted) {
        int phase = 0;
        while (p.offset() >= phaseEnds.get(phase).get(p.partition())) {
          phase++;
        }
        phaseOf.put(p.event().getEventId(), phase);
      }
    }
    Map<String, Boolean> flags = sharedRequest();
    int[] set = new int[4];
    int[] total = new int[4];
    flags.forEach(
        (id, flag) -> {
          int phase = phaseOf.get(id);
          total[phase]++;
          set[phase] += flag == null ? 0 : 1;
        });
    assertThat(total).as("completions in events_raw per phase").doesNotContain(0);
    assertThat(set).as("shared_request set, per phase A-D").containsExactly(0, 0, 0, total[3]);
    assertThat(flags.values()).as("some shared rides").contains(true);

    bootstrap(EVOLUTION.resolve("06.parquet"));
    Map<String, Boolean> backfilled = sharedRequest();
    phaseOf.forEach(
        (id, phase) -> {
          if (phase == 0 && backfilled.containsKey(id)) {
            assertThat(backfilled.get(id)).as("backfilled shared_request of " + id).isNotNull();
          }
        });
    assertThat(backfilled.keySet()).as("bootstrap replaced A's rows").containsAll(flags.keySet());
  }

  /** shared_request of every TripCompleted in events_raw, by event_id. */
  private static Map<String, Boolean> sharedRequest() throws Exception {
    Map<String, Boolean> out = new java.util.HashMap<>();
    var table = Catalogs.load(catalog).loadTable(Tables.EVENTS_RAW);
    table.refresh();
    try (var rows =
        org.apache.iceberg.data.IcebergGenerics.read(table)
            .where(org.apache.iceberg.expressions.Expressions.equal("event_type", "TripCompleted"))
            .select("event_id", "shared_request")
            .build()) {
      for (var r : rows) {
        out.put((String) r.getField("event_id"), (Boolean) r.getField("shared_request"));
      }
    }
    return out;
  }

  /**
   * Runs the Spark bootstrap job on {@code file}, in local mode inside the spark-master container.
   */
  private static void bootstrap(Path file) throws Exception {
    ContainerState spark = state("spark-master");
    spark.copyFileToContainer(
        org.testcontainers.utility.MountableFile.forHostPath(SPARK_JAR), "/tmp/spark-jobs-all.jar");
    spark.copyFileToContainer(
        org.testcontainers.utility.MountableFile.forHostPath(file), "/tmp/" + file.getFileName());
    var r =
        spark.execInContainer(
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[2]",
            "--driver-memory",
            "2g",
            "--class",
            "tripstream.spark.Main",
            "/tmp/spark-jobs-all.jar",
            "bootstrap",
            "--files",
            "/tmp/" + file.getFileName());
    assertThat(r.getExitCode()).as(r.getStdout() + r.getStderr()).isZero();
  }

  private static Map<Integer, Long> endOffsets(String topic) throws Exception {
    try (Admin admin = TopicEvents.admin(BOOTSTRAP)) {
      return admin
          .listOffsets(
              TopicEvents.partitions(admin, topic).stream()
                  .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest())))
          .all()
          .get()
          .entrySet()
          .stream()
          .collect(Collectors.toMap(e -> e.getKey().partition(), e -> e.getValue().offset()));
    }
  }

  /**
   * Stops a serving store for OUTAGE. Recovery is measured from the stop to the completion of the
   * first checkpoint triggered once the store is healthy again: checkpoints taken during the outage
   * can complete with the failing writes held as in-flight async state, so they don't show
   * recovery.
   */
  private static void outage(String service, int stopTimeoutS) throws Exception {
    Run run = Run.begin(service + "-down", 360, "/jobs/flink-jobs-all.jar");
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
    final List<String> jobArgs;
    String jobId;
    Process replay;
    final Instant started = Instant.now();
    final List<Duration> recoveries = new ArrayList<>();
    final AtomicLong maxLag = new AtomicLong();
    final AtomicLong lag = new AtomicLong(-1);
    final ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
    final Admin admin = TopicEvents.admin(BOOTSTRAP);

    private Run(String name, String topic, List<String> jobArgs, String jobId) {
      this.name = name;
      this.topic = topic;
      this.group = "zone-metrics-" + name;
      this.jobArgs = jobArgs;
      this.jobId = jobId;
      sampler.scheduleWithFixedDelay(this::sampleLag, 0, 2, TimeUnit.SECONDS);
    }

    /** Starts the scenario with the replayer sending DAY, paced at {@code speed}. */
    static Run begin(String name, int speed, String jar) throws Exception {
      Run run = begin(name, jar);
      run.replay =
          run.startReplay(
              REPLAY, TopicEvents.SCHEMA, MONTH, "-day", DAY, "-speed", Integer.toString(speed));
      return run;
    }

    /**
     * Starts the job on fresh stores and topic, without a replayer.
     *
     * @param withoutColumns columns to remove from the fresh Iceberg tables, so they start at the
     *     schema of an older build
     */
    static Run begin(String name, String jar, String... withoutColumns) throws Exception {
      String topic = "failure-" + name;
      Files.deleteIfExists(Path.of("build/replay-" + name + ".log"));
      resetStores(withoutColumns);
      TopicEvents.createTopic(BOOTSTRAP, topic, 12);
      List<String> args =
          List.of(
              "--topic",
              topic,
              "--group-id",
              "zone-metrics-" + name,
              "--checkpoint-interval-s",
              Long.toString(CHECKPOINT_INTERVAL.toSeconds()),
              // Longer than the scenario, so every zone's key must still be there at the end.
              "--redis-ttl-s",
              "7200");
      String job = submit(jar, null, args);
      awaitState(job, "RUNNING");
      current = new Run(name, topic, args, job);
      return current;
    }

    /** Replays {@code file} unpaced with {@code binary} and waits for it to exit. */
    void replay(Path binary, Path schema, Path file) throws Exception {
      replay = startReplay(binary, schema, file);
      assertThat(replay.waitFor(10, TimeUnit.MINUTES)).as("replay of " + file).isTrue();
      assertThat(replay.exitValue())
          .as("replay exit code; see build/replay-" + name + ".log")
          .isZero();
    }

    private Process startReplay(Path binary, Path schema, Path file, String... extra)
        throws Exception {
      List<String> cmd =
          new ArrayList<>(
              List.of(
                  binary.toString(),
                  "-brokers",
                  BOOTSTRAP,
                  "-registry",
                  REGISTRY,
                  "-topic",
                  topic,
                  "-schema",
                  schema.toString(),
                  "-metrics-addr=",
                  "-default-disorder"));
      cmd.addAll(List.of(extra));
      cmd.add(file.toString());
      return new ProcessBuilder(cmd)
          .redirectErrorStream(true)
          .redirectOutput(
              ProcessBuilder.Redirect.appendTo(Path.of("build/replay-" + name + ".log").toFile()))
          .start();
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
     * Returns what the topic held.
     */
    List<TopicEvents.Polled> finish(String injected) throws Exception {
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
      return sent;
    }
  }

  private static void resetStores(String... withoutColumns) throws java.io.IOException {
    var c = Catalogs.load(catalog);
    for (var id : List.of(Tables.EVENTS_RAW, Tables.EVENTS_LATE, Tables.ZONE_METRICS_5M)) {
      c.dropTable(id, true);
    }
    Tables.ensure(c);
    for (var id : List.of(Tables.EVENTS_RAW, Tables.EVENTS_LATE, Tables.ZONE_METRICS_5M)) {
      var t = c.loadTable(id);
      for (String col : withoutColumns) {
        if (t.schema().findField(col) != null) {
          t.updateSchema().deleteColumn(col).commit();
        }
      }
    }
    try (CqlSession s = cassandra(true)) {
      CassandraMigrations.apply(s, CassandraMigrations.DIR);
      for (String t : List.of("zone_metrics_by_zone", "zone_metrics_by_window")) {
        s.execute("TRUNCATE " + t);
      }
    }
    RedisClient.create("redis://localhost:6379").connect().sync().flushall();
  }

  private static CqlSession cassandra(boolean withKeyspace) {
    var b =
        CqlSession.builder()
            .addContactPoint(new InetSocketAddress("localhost", 9042))
            .withLocalDatacenter("datacenter1");
    return withKeyspace ? b.withKeyspace(ServingStores.KEYSPACE).build() : b.build();
  }

  private static String submit(String jar, String savepoint, List<String> args) throws Exception {
    List<String> cmd = new ArrayList<>(List.of("flink", "run", "-d"));
    if (savepoint != null) {
      cmd.addAll(List.of("-s", savepoint));
    }
    cmd.addAll(List.of("-c", "tripstream.flink.ZoneMetricsJob", jar));
    cmd.addAll(args);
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
    await(service + " healthy", Duration.ofMinutes(5), () -> healthy(id));
    return Instant.now();
  }

  private static boolean healthy(String containerId) {
    var health = DOCKER.inspectContainerCmd(containerId).exec().getState().getHealth();
    return health != null && "healthy".equals(health.getStatus());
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
        + " replayed with -default-disorder into a fresh 12-partition topic per scenario"
        + " (schema-evolution: four 5-minute slices of it, unpaced);"
        + " checkpoints every "
        + CHECKPOINT_INTERVAL.toSeconds()
        + " s\n"
        + "# recovery: failure to completion of the first checkpoint triggered after it (for"
        + " restarts and outages, after the component was healthy again)\n";
  }
}
