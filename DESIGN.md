# Design decisions

## Event contract: one envelope record, union payload
`schemas/trip_event.avsc` is one `TripEvent` (event_id, trip_id, event_time, zone_id) with `payload` a union of `TripRequested | DriverArrived | TripStarted | TripCompleted`, under `trip-events-value` (TopicNameStrategy), BACKWARD compatible. Lost: one record per type with TopicRecordNameStrategy. That means four subjects on one topic, and Flink's registry Avro format, Spark and Trino each expect one reader schema per topic. Adding a payload field, or a new type at the end of the union, stays BACKWARD compatible. Schemas are registered only by `make schemas-register`; the producer just looks its schema up. CI seeds an empty registry with the base branch's schema and rejects an incompatible change (`scripts/schema-compat-ci.sh`).

## Identity
`trip_id = <first 12 hex of the source file's SHA-256>-<0-based row index>` and `event_id = <trip_id>/<req|arr|pu|do>`, so every engine and every replay gets the same ids and dedupe works across runs. Lost: a content hash (two identical rows would collide) and UUIDs (not reproducible). If TLC republishes a month, the ids change, but `tlc-data.lock` fails first.

## Time
TLC datetimes are naive New York wall times. `tlc.LocalToUTC` takes the earlier instant in a DST overlap and shifts a DST-gap time forward by the gap, the same as `java.time.ZonedDateTime.ofLocal`, so Spark reproduces it with the standard library.

## Replay order: bounded reorder buffer
Rows trail a later row by up to 4.8 h of request time. The reader releases trips from a heap 8 h behind the newest request time, and fails on a row behind a released trip. About 400 MB RSS per month. Lost: an in-memory sort (~3 GB) and an external sort (a spill format to maintain).

## DriverArrived
The dictionary says on_scene is filled only for accessible-vehicle trips; in 2025-01/02 it is set on every Uber row. About 0.4% of kept trips have it outside [request, pickup]. They keep their other three events and get no DriverArrived, because dropping the trip would bias demand.

## Topic: 12 partitions keyed by trip_id
The trip_id key keeps a trip's events in order. One partition takes far more than our peak (~70 MB/s derived on one core), so the count is set by consumer parallelism: 12 divides evenly over 1–4, 6 or 12 subtasks, and repartitioning later remaps keys. Retention is 7 days, because Parquet is the system of record. zstd compression is applied on the producer. The record timestamp is the send time; event time is only in the payload.

## Disorder injection
Delays are in event time (an event delayed by d is sent when the stream reaches event_time + d), so downstream disorder doesn't depend on replay speed. Per event: on-time U(0, D], late = threshold + U(0, D], duplicate U[0, D] after the first copy, with D ≤ threshold. `replay.DefaultDisorder` is the one shared profile: 5% / 60 s on time, 0.2% late by 15 min, 0.5% duplicates.

## Versions
Flink, Spark and Trino share one Iceberg JDBC catalog (Postgres `iceberg_catalog`, `jdbc.schema-version=V1`) with data on MinIO via S3FileIO.

| Component | Version | Why |
|---|---|---|
| Flink | 2.3.1, Java 17 (image default) | newest Flink with an Iceberg runtime (`iceberg-flink-runtime-2.3`) |
| Iceberg | 1.12.0, format v2 | latest; ships `iceberg-spark-runtime-4.1_2.13` too |
| flink-connector-kafka | 5.1.0-2.3 | built for Flink 2.3 |
| Avro | 1.11.4 | flink-avro 2.3.1's version; generated classes match it |
| Hadoop client | 3.4.3 | only for the `Configuration` Iceberg's Flink catalog loader needs |
| Redpanda / Postgres | v26.3.2 / 18.7 | |
| Cassandra / Redis | 5.0.9 / 8.12.2; java-driver 4.19.4, Lettuce 7.9 | Cassandra 6.0 is still alpha |
| MinIO | RELEASE.2025-10-15T17-29-55Z, built from source in `docker/minio` | upstream archived the repo and stopped publishing images; the alternative was a third-party fork's image |

## Flink session mode
`make run-flink` submits to a long-running JobManager and TaskManager, and upgrades are stop-with-savepoint then resubmit. Lost: application mode, where each upgrade or extra job means rebuilding and restarting containers, for isolation that doesn't matter on one machine.

## Watermarks: 60 s, emitted as they advance
`make measure-lateness` replays 2025-01-15 into a scratch topic and measures how far each record trails its own partition's newest event time, which is what a per-split watermark sees (`bench/results/flink/lateness.txt`). Natural ordering: nothing trails. Default profile: p99 51 s, p99.5 56 s, on-time max 60 s (only second copies, dropped by dedupe, trail further), and injected late events trail by more than 10 min. So the bound is 60 s: on-time events never re-fire a window, at a fifth of a window of extra latency. The generator emits on the event that advances it rather than on a timer, so firings depend only on read order. Idleness is 1 min.

## Late data: decided per partition
Allowed lateness L is 3 min. An event is too late if its window ended more than L before *its own partition's* watermark (max event_time − 60 s − 1 ms, before the event). `LateByPartition` decides, chained to the source with each partition's maximum in union operator state. Too-late events go to `events_late`. Within L, an event re-fires and upserts its window. Every deduplicated event is in `events_raw`.

Lost: Flink's `allowedLateness` verdict, which is judged against the combined watermark of all partitions. That depends on how reads from different partitions interleave, so a replay after a crash can decide differently. A window re-fired into Cassandra and Redis before the crash would then never be corrected. The per-partition verdict depends only on offsets, so the tests predict `events_late` exactly. It never admits an event the window operator would drop, because the combined watermark is at most the event's partition's. The exception is a partition returning from idleness behind the others, which the replayer's global event-time order rules out. The window operator's own late output still goes to `events_late`, and its `lateAtWindow` counter should stay at 0.

Which store is correct when:
1. A window's row is emitted about 1 min after the window ends and replaced on late events for 3 more min. It is then final, except for too-late events.
2. `events_raw` is complete for a window once the checkpoint covering its last event commits (≤ 60 s).
3. UTC day D is closed once the watermark passes D+1 00:00 + 1 h. The daily rebuild then recomputes D from events_raw and replaces its rows, and Iceberg is exact for D. Anything later needs a backfill.

## Dedupe
The job keys on event_id with a 1 h processing-time TTL (RocksDB compaction-filter cleanup). A copy matters only while its window can change, which is 9 min of event time, and replays run at 1× or faster. Later copies reach events_raw again, and the batch rebuild dedupes them. Lost: an event-time timer per event, which is exact at any speed but doubles RocksDB writes.

## Metrics
All defined in `ZoneMetrics`. `completions` (TripCompleted by dropoff zone) is the supply proxy: a dropoff frees a driver in that zone. It is the same count, stored once, and the ratio is `demand_supply_proxy_ratio`. Wait p50/p90 are exact nearest-rank: pickups per zone-window in 2025-01 have a median of 6 and a maximum of 128, so a sketch would only add error. The accumulator is a Flink POJO, so fields can be added across savepoints.

## Iceberg layout and delivery
`make iceberg-migrate` creates buckets, the namespace and missing tables, and converges table properties; the job never creates tables. Day-one layout:
- events_raw / events_late: `day(event_time)` partitions, sort order `(zone_id, event_time)` for compaction, `write.distribution-mode=none`, because hash-by-day funnels the stream through one writer;
- zone_metrics_5m: `day(window_start)` partitions, identifier fields `(zone_id, window_start)`, upsert. Upsert writes an equality delete for every row, re-fired or not (70,237 deletes for 70,330 rows on one day), and readers merge them until batch compaction rewrites the files;
- 32 MB row groups: each open file buffers one in heap, and the 128 MB default ran the TaskManager out of heap while it caught up a backlog.

Exactly-once covers only these three tables. Kafka offsets and the data files written since the last checkpoint commit together, and the committer skips checkpoints already committed. It does not cover duplicates in the input (dedupe catches them only within the TTL), Flink counters (reset on restart), or the serving stores.

## Serving stores: Cassandra and Redis, at least once
Cassandra has one table per query (`cassandra/migrations/`): `zone_metrics_by_zone`, keyed by (zone_id, UTC day) and clustered by window_start DESC, serves a zone's series, and `zone_metrics_by_window`, keyed by window_start, serves ranking. Redis keeps a hash, `zone:<id>:latest`, with the newest window. There is one node, so RF is 1 and the consistency level is LOCAL_ONE. A real cluster would use NetworkTopologyStrategy, RF 3 and LOCAL_QUORUM.

Both sinks use Flink async I/O with the drivers, because there is no Cassandra connector release for Flink 2.x. Delivery is at least once: in-flight rows are checkpointed and re-sent after a restore, and a replay re-sends every firing since the checkpoint. The result is still correct:
- Every write is an upsert by primary key.
- Each row carries a version, taken per subtask in strictly increasing microseconds when the row arrives. It is the Cassandra cell timestamp and the Redis tiebreak within a window. A later firing wins however retries interleave, and a replay's versions beat anything written before the crash.
- The Redis script replaces the hash only for a newer window, or the same window at a higher version.
- With the per-partition late rule, a replay reproduces each window's final firing.

A failed write retries forever, with backoff capped at 5 s, and keeps its slot in the async queue. An outage therefore shows up as backpressure, stalled checkpoints and lag, not as lost rows. After 10 min the job fails and restarts from its checkpoint. Lost: skipping Redis writes while Redis is down. That would leave the previous window in place, looking current. Keys expire 15 min (wall time) after their last write, so a stalled pipeline shows as missing data.

`make test-failure` runs docker-compose.yml under Testcontainers and replays 2025-01-15 with the default disorder while it kills the TaskManager 10 times, restarts Redpanda, and stops Cassandra, then Redis, for 60 s each. After each scenario it drains the job and runs `Invariants`, which checks every store against a reference rebuilt from the topic (`bench/results/failure.txt`).
