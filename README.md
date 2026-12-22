# tripstream

tripstream replays NYC TLC high-volume for-hire trips (Uber rows) as trip lifecycle events into Redpanda. A Flink job (`flink-jobs/`) dedupes them and computes per-zone 5-minute demand, wait and supply-proxy metrics into Iceberg, Cassandra and Redis. Airflow (`airflow/dags/`) runs Spark jobs (`spark-jobs/`) that bootstrap whole months, rebuild each closed day from the event log, check it against the stream, gate it with data-quality checks, roll it up, republish it and compact the tables. A dbt project on Trino (`analytics/`) builds zone-hour analysis and a demand forecast. A Spring Boot API (`api/`) serves the metrics over REST and GraphQL, and Prometheus, Alertmanager and Grafana (`deploy/`) watch all of it. Design decisions: [DESIGN.md](DESIGN.md).

## Run and test

Requires Go (version in `producer/go.mod`), JDK 17, Docker and [uv](https://docs.astral.sh/uv/) (for ruff and the DAG tests).

```sh
make tlc-data MONTHS=2025-01,2025-02          # download into data/tlc/ and check tlc-data.lock
make up topic schemas-register iceberg-migrate cassandra-migrate   # the stack; topic, schema, tables
make run-flink                                # submit the zone-metrics job (UI on :8081)
make replay MONTHS=2025-01 SPEED=60           # 60x real time; SPEED=0 is as fast as possible
make replay MONTHS=2025-01 REPLAY_ARGS=-default-disorder   # the disorder profile the job is tuned for
make measure-lateness DAY=2025-01-15          # per-partition lateness of one replayed day
make zones-load                               # zone metadata into the API's database (after make up)
curl localhost:8090/v1/zones/161/live         # X-Data-Source says redis or cassandra-fallback
make bench-api                                # k6 knee search; then make bench-api RATE=<below the knee>
make analytics START=2025-01-01 END=2025-02-28   # dbt build per day, as the DAG runs it
make forecast-report                          # bench/results/analysis/forecast.txt
make trino-bench LABEL=after                  # bench/results/trino/after/: Trino layout benchmark (summary.md)
make test-analytics                           # re-running a dbt day changes nothing
make pg-migrate                               # dq_results and rebuild baselines (Postgres db tripstream)
make backfill START=2025-01-01 END=2025-01-31 # tripstream_daily for those UTC days (Airflow UI on :8080)
make bench-batch                              # bootstrap every month in data/tlc, then one rebuild and maintenance
ALERT_WEBHOOK_URL=https://example.invalid/hook make up   # alerts to a webhook
make test-rules                               # promtool: config check and alert rule unit tests
make lint test test-integration
make test-airflow                             # DAG end to end on the running stack
make down test-failure                        # failure suite on its own copy of the stack (~45 min)
```

## Results

<!-- docs-check: every number in this table must appear in the file it links to (make docs-check). -->
| What | Result |
|---|---|
| Events loaded (bootstrap, 2025-01 / 2025-02) | [60856122](bench/results/batch/bootstrap.txt) / [57155767](bench/results/batch/bootstrap.txt) |
| Bootstrap one month (Spark, 4 cores) | [101.2](bench/results/batch/bootstrap.txt) s |
| Rebuild one day | [18](bench/results/batch/daily.txt) s spark-submit wall time |
| Replayer, unpaced | [41472](bench/results/flink/lateness.txt) events/s |
| Failure suite (TaskManager kills, Redpanda restart, Cassandra and Redis outages, schema upgrade) | [invariant violations 0](bench/results/failure.txt) in every scenario; slowest TaskManager recovery [23.8](bench/results/failure.txt) s |
| API held load, cache on | [1378.9](bench/results/api/steady-1500-cache-on.txt) req/s, p99 [14.08](bench/results/api/steady-1500-cache-on.txt) ms, errors [0.000](bench/results/api/steady-1500-cache-on.txt)% |
| Trino vs Spark on a month of events | identical, e.g. TripCompleted [14310202](bench/results/analysis/trino-vs-spark.txt) |
| Streamed day, uncompacted vs compacted (DQ duplicate check) | [12603](bench/results/trino/summary.md) ms vs [2308](bench/results/trino/summary.md) ms |
| Demand forecast, holdout WAPE (4-week mean / weighted trend / last week) | [0.1355](bench/results/analysis/forecast.txt) / [0.1502](bench/results/analysis/forecast.txt) / [0.1833](bench/results/analysis/forecast.txt) |

## Delivery and late data

Iceberg (`events_raw`, `events_late`, `zone_metrics_5m`) is written exactly once through Flink checkpoints. Cassandra and Redis are at least once, made safe by upserts with per-subtask increasing versions, so a replay after a restore rewrites the same rows.

The watermark trails each partition's newest event by 60 s and a window accepts events up to 3 minutes after it closes. Later events go to `events_late`, and the daily rebuild folds them into the closed day, so Iceberg is exact for every day the batch has processed.

## Limitations

- Supply is a proxy (completions in a zone), not real driver data.
- Disorder, lateness and duplicates are injected by the replayer, not real network behaviour.
- Everything runs on a single node: replication factor 1 and one broker.
- The scale run (a month replayed at the sustained maximum, with a one-month backfill) and the fareledger `fares` profile were not done.

Data: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), HVFHV 2025-01 and 2025-02, Uber (HV0003) rows only, published by the NYC Taxi and Limousine Commission as open data; see that page for its terms of use. Cleaning counts: [bench/results/tlc/cleaning.txt](bench/results/tlc/cleaning.txt).

## How AI tools were used

The code was written with Claude Code, from a phased plan. Its output was checked against independent references: golden event files shared by the Go replayer and the Spark bootstrap, a batch rebuild compared window by window with the stream (parity check), the failure suite's invariant check after every injected failure, re-run tests for every batch and dbt job, and Trino results compared with Spark.
