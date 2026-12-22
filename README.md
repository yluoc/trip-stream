# tripstream

tripstream replays NYC TLC high-volume for-hire trips (Uber rows) as trip lifecycle events into Redpanda. A Flink job (`flink-jobs/`) dedupes them and computes per-zone 5-minute demand, wait and supply-proxy metrics into Iceberg, Cassandra and Redis. Airflow (`airflow/dags/`) runs Spark jobs (`spark-jobs/`) that bootstrap whole months, rebuild each closed day from the event log, check it against the stream, gate it with data-quality checks, roll it up, republish it and compact the tables. A dbt project on Trino (`analytics/`) builds zone-hour analysis and a demand forecast. A Spring Boot API (`api/`) serves the metrics over REST and GraphQL, and Prometheus, Alertmanager and Grafana (`deploy/`) watch all of it. Design decisions: [DESIGN.md](DESIGN.md).

## Run and test

Requires Go (version in `producer/go.mod`), JDK 17, Docker and [uv](https://docs.astral.sh/uv/) (for ruff, the DAG tests and dbt parse).

```sh
make tlc-data MONTHS=2025-01,2025-02          # download into data/tlc/ and check tlc-data.lock
make up topic schemas-register iceberg-migrate cassandra-migrate   # the stack; topic, schema, tables
make run-flink                                # submit the zone-metrics job (UI on :8081)
make replay MONTHS=2025-01 SPEED=60           # 60x real time; SPEED=0 is as fast as possible
make replay MONTHS=2025-01 REPLAY_ARGS=-default-disorder   # the disorder profile the job is tuned for
make zones-load                               # zone metadata into the API's database (after make up)
curl localhost:8090/v1/zones/161/live         # X-Data-Source says redis or cassandra-fallback
make analytics START=2025-01-01 END=2025-02-28   # dbt build per day, as the DAG runs it
make test-analytics                           # re-running a dbt day changes nothing
make pg-migrate                               # dq_results and rebuild baselines (Postgres db tripstream)
make backfill START=2025-01-01 END=2025-01-31 # tripstream_daily for those UTC days (Airflow UI on :8080)
ALERT_WEBHOOK_URL=https://example.invalid/hook make up   # alerts to a webhook
make test-rules                               # promtool: config check and alert rule unit tests
make lint test test-integration
make test-airflow                             # DAG end to end on the running stack
make down test-failure                        # failure suite on its own copy of the stack (~45 min)
```

## Measured results

Measured on one laptop (Ryzen 9 7845HX, 24 threads, 21 GiB RAM, WSL2) with the whole stack in Docker; the raw output is not kept in the repo.

- Data: 2025-01 and 2025-02, 118 million events from 29.5 million Uber trips (60.9 M and 57.2 M events); about 75% of HVFHV rows are Uber.
- Batch: bootstrapping a month in Spark (4 cores) takes about 100 s; rebuilding one day about 18 s; a daily DAG run, including DQ, parity, rollups, dbt and maintenance, 2–3.5 min.
- Replayer: about 41,000 events/s unpaced.
- Failure suite: 10 TaskManager kills, a Redpanda restart, 60 s Cassandra and Redis outages and a schema upgrade across a savepoint, with 0 invariant violations; recovery took 12–24 s after a kill.
- API: 1,379 req/s held for 10 minutes with p99 14 ms and no errors; throughput stops at about 3,700 req/s.
- Trino matched Spark exactly on a month of events, for example 14,310,202 completed trips.
- Compaction: a streamed day before compaction is about 6,000 small files, and its batch queries take 2.6–10x longer (DQ duplicate check 12.6 s vs 2.3 s compacted).
- Forecast, one week ahead, last 14 days held out, 240 zones: WAPE 0.136 for the 4-week mean, 0.150 for the weighted trend, 0.183 for last week.

## Delivery and late data

Iceberg (`events_raw`, `events_late`, `zone_metrics_5m`) is written exactly once through Flink checkpoints. Cassandra and Redis are at least once, made safe by upserts with per-subtask increasing versions, so a replay after a restore rewrites the same rows.

The watermark trails each partition's newest event by 60 s and a window accepts events up to 3 minutes after it closes. Later events go to `events_late`, and the daily rebuild folds them into the closed day, so Iceberg is exact for every day the batch has processed.

## Limitations

- Supply is a proxy (completions in a zone), not real driver data.
- Disorder, lateness and duplicates are injected by the replayer, not real network behaviour.
- Everything runs on a single node: replication factor 1 and one broker.
- No full-month scale run and no fareledger `fares` profile.

Data: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), HVFHV 2025-01 and 2025-02, Uber (HV0003) rows only, published by the NYC Taxi and Limousine Commission as open data; see that page for its terms of use.

## How AI tools were used

The code was written with Claude Code, from a phased plan. Its output was checked against independent references: golden event files shared by the Go replayer and the Spark bootstrap, a batch rebuild compared window by window with the stream (parity check), the failure suite's invariant check after every injected failure, re-run tests for every batch and dbt job, and Trino results compared with Spark.
