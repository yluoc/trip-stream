# tripstream

A streaming and batch pipeline over NYC TLC High Volume For-Hire Vehicle trip records (Uber rows only). `producer/` reads the monthly Parquet files, derives trip lifecycle events (TripRequested, DriverArrived, TripStarted, TripCompleted) and replays them into Redpanda in event-time order. Replay speed is configurable, and seeded disorder, lateness and duplicates can be injected.

`flink-jobs/` is a Flink job that dedupes those events, computes per-zone 5-minute demand and supply-proxy metrics, and writes `trips.events_raw`, `trips.zone_metrics_5m` and `trips.events_late` to Iceberg (JDBC catalog in Postgres, data on MinIO). It also serves the metrics from Cassandra (a zone's series; all zones in a window) and Redis (each zone's latest window).

Requires Go (version in `producer/go.mod`), JDK 17 and Docker.

```sh
make tlc-data MONTHS=2025-01,2025-02          # download into data/tlc/ and check tlc-data.lock
make up topic schemas-register iceberg-migrate cassandra-migrate   # the stack; topic, schema, tables
make run-flink                                # submit the zone-metrics job (UI on :8081)
make replay MONTHS=2025-01 SPEED=60           # 60x real time; SPEED=0 is as fast as possible
make replay MONTHS=2025-01 REPLAY_ARGS=-default-disorder   # the disorder profile the job is tuned for
make measure-lateness DAY=2025-01-15          # per-partition lateness of one replayed day
make lint test test-integration
make down test-failure                        # failure suite on its own copy of the stack (~45 min)
```

Replay metrics are served on `:9464/metrics`. Cleaning counts per month: `bench/results/tlc/cleaning.txt`. Failure and recovery results: `bench/results/failure.txt`.

Data: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), HVFHV 2025-01 and 2025-02, Uber (HV0003) rows only.
