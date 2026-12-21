# Design decisions

## Event contract: one envelope record with a union payload
`schemas/trip_event.avsc` is a single `TripEvent` record (event_id, trip_id, event_time, zone_id) whose `payload` is a union of `TripRequested | DriverArrived | TripStarted | TripCompleted`, registered under `trip-events-value` (TopicNameStrategy) with BACKWARD compatibility.

Lost: one record per type with TopicRecordNameStrategy. That gives four subjects on one topic; Flink's registry Avro format, Trino's Kafka connector and Spark all expect one reader schema per topic, so every consumer would need a custom deserializer that dispatches on schema id. The envelope also lets consumers dedupe, key and window on the common fields without looking at the payload. Adding a field to one payload record, or adding a new payload type at the end of the union, is still a BACKWARD-compatible change.

Schemas are registered by `make schemas-register`, never by the producer, which only looks its schema up and fails if it is missing. CI registers the base branch's schema in an empty Redpanda and fails if the working tree's schema is not BACKWARD compatible with it (`scripts/schema-compat-ci.sh`).

## Identity: trip_id from file hash and row index
`trip_id = <first 12 hex of source file SHA-256>-<0-based row index, all licensees counted>`, and `event_id = <trip_id>/<req|arr|pu|do>`. Any engine that reads the same file gets the same ids without coordination, and a replay re-sends identical event_ids, so dedupe works across runs. Lost: a hash of row contents (two identical rows would collide, and nothing in the data rules them out) and a UUID (not reproducible). If TLC republishes a month, the hash changes and so do the ids. That is intended, because the lock file then fails first.

## Time
TLC datetimes are naive New York wall times. `tlc.LocalToUTC` resolves a DST overlap to the earlier instant and moves a time in a DST gap forward by the gap, the same as `java.time.ZonedDateTime.ofLocal`, so the Spark bootstrap job reproduces it with the standard library. Event times are milliseconds (the schema precision); TLC times are whole seconds.

## Replay order: bounded reorder buffer, not a sort
The monthly files are not in request order: a row can appear up to 3.8 h (2025-01) / 4.8 h (2025-02) of request time after a later one. The reader keeps a heap of trips and releases a trip once the highest request time seen is 8 h past it, and it fails the run if a row arrives behind an already-released trip. Events then go through a second heap bounded by the longest kept trip (4 h request→dropoff, the `too_long` rule). Memory is ~400 MB RSS for a 15 M-trip month. Lost: sorting a month in memory (~3 GB) and an external sort (a spill format plus a merge step to maintain, for disorder this small).

## DriverArrived and on_scene
The data dictionary says on_scene_datetime is filled only for accessible-vehicle trips, but in 2025-01/02 it is non-null on every Uber row. About 0.4% of kept trips have it before the request or after the pickup. Those trips are kept, with no DriverArrived event, instead of being dropped: the other three events are still valid, and dropping them would bias demand counts. The count is in `bench/results/tlc/cleaning.txt`.

## Topic: trip-events, 12 partitions, keyed by trip_id
Keying by trip_id keeps a trip's events in order within one partition. 12 partitions: one Redpanda partition takes far more than our peak (the dry run derives ~690 k events/s ≈ 70 MB/s on one core; one month is 61 M events), so the partition count is set by consumer parallelism instead. 12 splits evenly across 1, 2, 3, 4, 6 or 12 Flink source subtasks on this 24-core machine. Rebalancing is not free (key→partition mapping changes), so we start with headroom rather than the minimum. Retention is 7 days: Kafka is not the system of record, because any month can be replayed from Parquet. Compression is zstd on the producer, and the topic keeps the producer's batches (`compression.type=producer`). The record timestamp is CreateTime, set to the send time; event time lives only in the payload, so pipeline latency can be measured from the record timestamp.

## Disorder injection
Delays are applied in event time: an event delayed by d is sent when the stream reaches event_time + d, so the disorder downstream sees does not depend on replay speed. Three seeded draws per event: on-time disorder U(0, D], late = threshold + U(0, D], and a duplicate sent U[0, D] after the first copy. D must not exceed the threshold, so on-time disorder can never turn into lateness. The run summary reports the achieved rates and the observed out-of-order fraction and maximum lag.
