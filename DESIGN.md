# Design decisions

## Event contract: one envelope record, union payload
`schemas/trip_event.avsc` is one `TripEvent` (event_id, trip_id, event_time, zone_id) whose `payload` is a union of the four event types, under `trip-events-value` (TopicNameStrategy), BACKWARD compatible. Lost: one record per type with TopicRecordNameStrategy, which means four subjects on one topic where Flink, Spark and Trino each expect one reader schema per topic. Only `make schemas-register` registers; CI rejects an incompatible change against the base branch's schema.

## Schema evolution
Consumers use Avro specific records resolved through the registry, so an old reader skips a field it doesn't know and a new reader fills a missing one from its default. Adding a field (as `TripCompleted.shared_request` was):
1. Add it to `trip_event.avsc` as a union with null first and `"default": null`; `make schemas-check` must pass (BACKWARD), then `make schemas-register`. Producers may now send it; running jobs ignore it.
2. Add it as an optional column to `Tables.EVENT_SCHEMA` and run `make iceberg-migrate` while the old job runs (its sink writes its own columns by name).
3. Stop the job with a savepoint and start the new build from it; new events carry the value, old events in the topic read as null.
4. Backfill history with `bootstrap` over the source months, which replaces each file's rows, streamed ones included.
5. Only then make readers (DQ checks, rollups) depend on the column.

Lost: a required field or one without a default (the registry rejects it, `schema_compat_integration_test.go`), and letting the job evolve the Iceberg table on write, as under job upgrades below.

## Identity
`trip_id = <first 12 hex of the file's SHA-256>-<row index>`, `event_id = <trip_id>/<req|arr|pu|do>`: every engine and every replay derives the same ids, so dedupe works across runs. Lost: a content hash (identical rows collide) and UUIDs (not reproducible).

## Time
TLC datetimes are naive New York wall times. `tlc.LocalToUTC` resolves DST overlaps to the earlier instant and shifts gap times forward, as `ZonedDateTime.ofLocal` does, so Spark reproduces it with the standard library.

## Replay order and disorder
Rows trail later rows by up to 4.8 h of request time; the reader releases trips from a heap 8 h behind the newest request (~400 MB RSS a month) and fails on anything older. Lost: an in-memory sort (~3 GB) or an external one. Injected delays are in event time (sent when the stream reaches event_time + d), so disorder doesn't depend on replay speed. `replay.DefaultDisorder`: 5% on time within 60 s, 0.2% late by 15 min, 0.5% duplicates.

## DriverArrived
on_scene is documented for accessible-vehicle trips only but is set on every 2025 Uber row. The 0.4% of trips with it outside [request, pickup] keep their other events and get no DriverArrived; dropping the trip would bias demand.

## Topic: 12 partitions keyed by trip_id
The key keeps a trip's events in order. One partition far exceeds our peak, so the count follows consumer parallelism: 12 divides over 1–4, 6 and 12 subtasks. Retention is 7 days because Parquet is the system of record.

## Versions
Flink, Spark and Trino share one Iceberg JDBC catalog (Postgres) with data on MinIO.

| Component | Version | Why |
|---|---|---|
| Flink | 2.3.1, Java 17 | newest Flink with an Iceberg runtime |
| Iceberg | 1.12.0, format v2 | latest; also ships the Spark 4.1 runtime |
| flink-connector-kafka | 5.1.0-2.3 (kafka-clients 4.2) | built for Flink 2.3 |
| Redpanda / Postgres | v26.3.2 / 18.7 | |
| Cassandra / Redis | 5.0.9 / 8.12.2 | Cassandra 6.0 is alpha |
| MinIO | 2025-10-15, built in `docker/minio` | upstream stopped publishing images; the alternative was a third-party fork |
| Spark | 4.1.4, Scala 2.13, standalone | the newest line Iceberg 1.12 ships a runtime for |
| Airflow | 3.4.1, LocalExecutor, provider apache-spark 6.4.0 | installed against the official constraints file |
| Prometheus / Alertmanager / Pushgateway | v3.17.0 / v0.35.1 / v1.11.5 | |
| Grafana / statsd-exporter | 13.3.3 / v0.31.0 | |
| Trino / dbt | 484 / dbt-core 1.12.8, dbt-trino 1.12.0 | latest; dbt 2 has no Trino adapter |
| Spring Boot | 3.5.16 (BOM as a Gradle platform) | latest 3.x; the platform leaves the catalog's Testcontainers 2 alone |

## Flink session mode
Jobs are submitted to a long-running cluster and upgraded by stop-with-savepoint and resubmit. Lost: application mode, which rebuilds containers per upgrade for isolation that doesn't matter on one machine. The JDBC driver, Iceberg, Hadoop and the AWS SDK live in the image's lib/, not the job jar: loaded per job, the driver broke every later job on the TaskManager, and their JVM-lifetime threads pinned each job's classes (~120 MB of metaspace per submission or restart). Lost: per-job library versions; the image and `gradle/libs.versions.toml` must move together.

## Watermarks and late data
Bounded out-of-orderness of 60 s, emitted on the event that advances it: measured p99.5 lateness of on-time events is 56 s, max 60 s (2025-01-15 replayed with and without the default disorder). Allowed lateness L is 3 min. An event is too late if its window ended more than L before *its own partition's* watermark; `LateByPartition`, chained to the source with per-partition maxima in union state, decides before dedupe. Too-late events go to `events_late`; within L an event re-fires and upserts its window.

Lost: Flink's verdict against the combined watermark, which depends on how partitions interleave, so a replay after a crash could decide differently and leave a re-fired window wrong in Cassandra and Redis forever. The per-partition verdict depends only on offsets, so tests predict `events_late` exactly, and it never admits what the window operator would drop (the combined watermark is at most the partition's).

A window's row appears about 1 min after it ends and is final 3 min later. UTC day D is closed once the watermark passes D+1 01:00; the daily rebuild then makes Iceberg exact for D.

## Dedupe
Keyed on event_id with a 1 h processing-time TTL. A copy matters only while its window can change (9 min of event time), and replays run at 1× or faster; later copies are removed by the batch rebuild. Lost: an event-time timer per event, exact at any speed but double the RocksDB writes.

## Iceberg layout and delivery
`make iceberg-migrate` owns DDL; the job never creates tables. events_raw/events_late are `day(event_time)` partitioned with `write.distribution-mode=none` (hash-by-day funnels the stream through one writer). zone_metrics_5m is upserted on `(zone_id, window_start)`, which writes an equality delete per row until batch compaction. Row groups are 32 MB: the 128 MB default ran the TaskManager out of heap catching up a backlog. Exactly-once covers these three tables only.

## Serving stores: Cassandra and Redis, at least once
Cassandra has one table per query (series by zone and UTC day; ranking by window); Redis keeps `zone:<id>:latest`. Single node: RF 1, LOCAL_ONE (a cluster would use RF 3, LOCAL_QUORUM). Both sinks are async I/O on the drivers, since no Cassandra connector supports Flink 2.x. Duplicates after a restore are harmless: every write is an upsert, each row carries a per-subtask strictly increasing microsecond version (Cassandra's cell timestamp, Redis's tiebreak), the Redis script only accepts a newer window or a higher version, and the per-partition late rule makes a replay reproduce each window's final firing.

A failed write retries with backoff capped at 5 s and keeps its slot, so an outage becomes backpressure and lag, not lost rows; after 10 min the job restarts from its checkpoint. Lost: skipping Redis while it is down, which would leave a stale window looking current. Keys expire 15 min after their last write, so a stalled pipeline shows as missing data. Redis appends with fsync every second, so a Redis crash can lose up to a second of latest-window writes until the next firing.

## Kafka consumer: no rebootstrap
The source sets `metadata.recovery.strategy=none`. With the Kafka 4 default, a consumer that lost its only broker dropped its cached topic ids, opened a fetch session by topic name, then fetched by id; Redpanda returned no data for that session indefinitely (found by the Redpanda-restart scenario, 3 of 12 partitions stuck). With a single bootstrap address rebootstrapping gains nothing. Revisit if bootstrap addresses can change under a running job.

## Job upgrades: migrate stores first, then savepoint
To add a metric: add it as a nullable field to the accumulator, row and store schemas; run `make iceberg-migrate` and the CQL migration (`ADD IF NOT EXISTS`) while the old job runs, which keeps working because every sink writes its own column list by name; then stop with a savepoint and start the new job from it. Flink's POJO serializer restores old state through the no-arg constructor, so the field is null for windows open at the upgrade rather than a partial sum. Lost: the job adding columns itself, which needs DDL rights in production and turns a deploy into a schema change.

Restorable from a savepoint: added accumulator fields, row components and operators. A fresh start (or State Processor API) is needed for a changed uid, key type, window or state type, removed state, or a required column.

## Batch: Spark in client mode from Airflow
Tasks call spark-submit in client mode, so the driver runs inside the task on the scheduler container, which carries the Spark image's Java, Spark and catalog jars. Lost: cluster mode, where Airflow polls the master for driver state and the driver's log stays on the worker. Cassandra writes use the Java driver from `foreachPartition`: the Spark Cassandra Connector stops at Spark 3.5. Lost: the connector's write tuning; prepared upserts with 64 in flight per partition are enough for a day's 76k rows.

## Daily correction
A `tripstream_daily` run processes UTC day D = `data_interval_start` (CronDataIntervalTimetable, since Airflow 3's `@daily` has no data interval). The sensor waits until `events_raw` holds an event at or after D+1 01:01, i.e. the watermark is past D+1 01:00 (above). The last bootstrapped day before the stream starts has nothing after it and never closes that way; `skip_closure_check` is for such days.

`rebuild_day` replaces D's `zone_metrics_5m` rows with metrics from `events_raw ∪ events_late`, deduped on event_id, as one overwrite-by-filter commit. A re-run writes identical rows in a new overwrite commit, and `bootstrap` replaces only rows whose trip_id carries its file's hash, so re-running either is safe (`BatchIdempotencyIT`). Bootstrap deletes those rows, then appends: two commits, so a reader between them misses the file. Lost: overwrite-by-filter in one commit, which Iceberg applies only by dropping whole data files, and streamed files (and days compacted across a month boundary) mix source files; the schema-evolution scenario hit this. Before D's first rebuild, the 5m snapshot id goes to Postgres `rebuild_baselines`; `parity_check` compares the rebuild with that snapshot, not with the previous rebuild. Each difference is a changed window or one only one side has; one explained by an `events_late` event in that window is expected. Counts per category go to `dq_results`; unexplained ones are a DQ warning, not a stop: the rebuild comes from the full event log, so an unexplained difference points at the stream, and publishing the rebuild is the fix. The Cassandra publish deletes D's keys that the rebuild doesn't have, then upserts, all at one wall-clock timestamp, which is newer than the stream's writes to a closed day.

Maintenance compacts each table's day (sort on the time column for the streamed tables, which also applies the 5m table's equality deletes), rewrites manifests, and expires snapshots older than 2 days for the streamed tables (a commit per checkpoint is ~8,600 a day; rebuilds read data, not history, and a baseline is used within the same run) and 14 days for the rollups. Orphan files older than 3 days are removed, well past any open Flink checkpoint or bootstrap, listed through S3FileIO since the image has no Hadoop S3 filesystem. Lost: one long history for audit, which Iceberg's time travel would make costly to plan against.

## Data quality
Checks are SQL files in `spark-jobs/src/main/resources/dq/` with a threshold in `DataQuality.CHECKS`, run by Spark over day-filtered views; each writes a row to `dq_results` and gauges to the Pushgateway. Lost: running them on Trino, which arrived later; the checks gate a Spark rebuild in the same run, and the layout benchmark ports three of them to Trino only to measure scans. `dq_blocking` runs before the rebuild with no retries and stops the run; `dq_warnings` runs after the parity check and blocks nothing. Thresholds come from Jan–Feb 2025 (bootstrapped, per day):
- volume: distinct events / mean of the same weekday over the 4 prior weeks ≥ 0.7. Normal days ran 0.95–1.11; 0.7 still passes Jan 2 (0.78) and New Year's Day (0.86) and catches a partial day (Mar 1 had 0.27). Needs all 4 history days, else no verdict.
- duplicate event_ids: ids whose copies differ in content, = 0. Identical copies are legitimate (dedupe's TTL, a copy in both tables) and the rebuild drops them; differing ones mean two producers disagree.
- required fields null: per event type, = 0.
- warnings: wait > 1 h (worst day 0.013% of trips, limit 0.1%); speed outside 1–100 km/h (0.03%, limit 0.3%); fare per mile outside $0.50–$100 (0.10%, limit 0.5%); events past L (limit 1% of events; the default disorder injects 0.2%); unexplained parity windows (0).

## Monitoring
Prometheus scrapes Flink's and Redpanda's native endpoints, the replayer, the API, the freshness exporter and the Pushgateway; Airflow 3.4 emits StatsD or OpenTelemetry only, so it goes through statsd-exporter. Redpanda exports group lag only with `enable_consumer_group_metrics` set (`make up` sets it). Times in the stream are replay time: freshness and watermark lag are measured against `tripstream_replay_clock_seconds`, the event time the replayer has reached, so thresholds are in event time. Lost: wall-clock lag, which is meaningless for a replay.

The `freshness` service probes each store's newest window end every 15 s (Iceberg from manifest column bounds, Redis from the `latest` hashes, Cassandra by zone around the last day seen); freshness is a recording rule, clock minus window end. Each threshold is an event-time budget plus wall-time delays times the measured replay speed: Redis and Cassandra 15 min (a window lands ~1 min after it ends, final 3 min later) plus 45 s for probe, scrape and evaluation; Iceberg adds two 60 s checkpoints; the watermark 10 min plus 30 s. Lost: fixed event-time thresholds, which at 30x were already off by ±10 min of sampling skew. Consumer lag is a sawtooth between checkpoints whose peak rises with traffic, so "growing for 10 min" means every sample in the last 4 min is above every sample 6–10 min ago, held 6 min, and more than 3 min of ingest behind; a record-count floor fired on the evening ramp of a healthy replay. Alerts carry `priority` (page/ticket), since DQ gauges already use `severity`. Alertmanager reads its webhook from a file written from `ALERT_WEBHOOK_URL` at start; with none set it has no receiver.

## API
Spring MVC, not WebFlux: Postgres is JDBC and each Cassandra fan-out is joined within the request, so reactive drivers end to end would buy nothing at the measured load. Lost: fewer threads held while a store is slow; timeouts bound that. `tables.ServingStores` holds the CQL inserts and Redis script shared by Flink, Spark and the API tests, so test rows have the sinks' shape.

Zones 264 ("Unknown") and 265 ("Outside of NYC") name no place: the loader nulls the CSV's "N/A" and "Unknown", and a zone without a borough is a `placeholder`, served everywhere but never ranked.

Live reads Redis; on a miss or error it serves the newest Cassandra window from the newest day Redis has shown this process (else today) and the day before, with `fresh: false`, a `fallbackReason` and `X-Data-Source: cassandra-fallback`. Lost: looking further back, which serves day-old data to clients that ignore `fresh`; so after a cold start while an old day is replayed, live is 404.

1h series are summed in the service from 5-minute rows (the 31-day cap is ~8,900 rows over 31 partitions read in parallel; under load 1h p99 is within 1.5x of 5m). Lost: an hourly table, doubling the stream's and the publish's writes, which could disagree with the 5-minute one. Hourly wait percentiles are null, not averaged. Caps: 7 days at 5m (one 2,016-row page), 31 at 1h. A cursor encodes its list and parameters, so another list rejects it. GraphQL batches `zone` and `live` through DataLoader (`topZones` with nested live is one Redis call, counted by `DataLoaderIT`), and caps depth at 15 (introspection needs 13) and complexity at 500 (`series` 50, `live` 5).

Only zone metadata is cached: one Caffeine entry, refreshed in the background every 5 min; an empty table is not cached. Readiness needs that entry and Cassandra, not Redis (live falls back) or Postgres (behind the cache).

The load test (k6) shared one laptop with the stores, Flink and a 12x replay, so tails varied between runs. Knee, from 60 s steps: p99 7 ms at 3,500 req/s, then throughput stops at ~3,700 and p99 is 0.8 s. 10-minute holds at 2,500 stalled every few minutes (Cassandra young GC on a 768 MB heap, k6 and Flink compete for 24 threads), so the target is 1,500: in two holds each with the cache on and off, no errors; p99 13–14 ms on, 5–32 ms off. The cache halves the p50 of metadata-only reads (0.4 vs 0.8–1.3 ms) and removes ~900 Postgres queries/s (p99.9 up to 67 ms); nothing else showed a reason to cache.

Timeouts are ~10x the dependency p99.9 at the target and above the worst stall at 2,500: Cassandra 500 ms (p99.9 7–45 ms, stall 320 ms); Redis 100 ms (p99.9 3–8 ms, stall 34 ms; a timeout costs only the fallback); Postgres 1 s, off the request path.

## Analytics: dbt on Trino
Trino 484 reads the shared JDBC catalog (it matched Spark exactly on a month of `events_raw`) and zone metadata through a PostgreSQL catalog on the API's `zones` database, so the lookup has one copy. dbt runs in its own venv in the Airflow image (Airflow's constraints pin conflicting packages). `tripstream_daily` runs `dbt build` for D after the rollups; maintenance waits for it.

Daily models are incremental, delete+insert on `day`, reading only D and its look-back, so re-running a date replaces it (`make test-analytics`). Models spanning days (supply-gap runs cross midnight; the forecast's holdout is the end of the data) are rebuilt whole: a few hundred thousand zone-hours. Lost: a daily full pass over `events_raw` (beyond Trino's 3 GB heap here) and dbt's own state-based incrementals (re-running an old date would skip it). Waits are recomputed from events with the stream's nearest-rank definition, since the hourly rollup can't carry percentiles; a test checks the pickups behind them equal the rollup's. HVFHV has no rider or driver ids, so there is no cohort analysis.

The forecast is one week ahead: a prediction for hour t reads only hours ≤ t − 168 h, and the holdout is the last 14 loaded days, after every validation hour (a singular test). Nothing is fitted; the weighted model's weights and trend clip were fixed before scoring, and it lost to the 4-week mean (holdout WAPE 0.150 vs 0.136). Lost: tuning on the holdout until it wins.

## Iceberg layout, measured on Trino
Measured with EXPLAIN ANALYZE on the dbt models, DQ and parity queries and two on-call lookups. The events tables keep day partitions, a (zone_id, event_time) sort applied by daily compaction, and 32 MB row groups: one zone over a month reads 15 of 857 MB through Parquet column indexes, and trip_id's `<file hash>-<row>` form prunes a trip lookup to its day by min/max alone. Lost: a bloom filter on trip_id (no gain; the day is one row group that holds the trip), 8 MB row groups (slower multi-day scans), and bucketing by zone (16x the stream's files for a query already at 200 ms). The dbt tables compact their run's month after each run: daily delete+insert had left ~100 files and ~40 delete files per table. A streamed day uncompacted is ~5,800 files and 1,150 equality-delete files, 2.6–10x slower to query; only batch reads closed days, so compaction stays daily, right after the rebuild.

## Failure testing
`make test-failure` runs docker-compose.yml under Testcontainers, replays 2025-01-15 with the default disorder, and kills the TaskManager 10 times, restarts Redpanda, stops Cassandra and Redis for 60 s each, and runs the schema-evolution procedure above across a savepoint upgrade from `UPGRADE_FROM`, alternating its replayer and the current one. After each scenario it drains the job and checks every store against a reference rebuilt from the topic (`build/failure.txt`).
