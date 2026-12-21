# tripstream

A streaming and batch pipeline over NYC TLC High Volume For-Hire Vehicle trip records (Uber rows only). `producer/` reads the monthly Parquet files, derives trip lifecycle events (TripRequested, DriverArrived, TripStarted, TripCompleted) and replays them into Redpanda in event-time order. Replay speed is configurable, and seeded disorder, lateness and duplicates can be injected.

`flink-jobs/` is a Flink job that dedupes those events, computes per-zone 5-minute demand and supply-proxy metrics, and writes `trips.events_raw`, `trips.zone_metrics_5m` and `trips.events_late` to Iceberg (JDBC catalog in Postgres, data on MinIO). It also serves the metrics from Cassandra (a zone's series; all zones in a window) and Redis (each zone's latest window).

`spark-jobs/` holds the batch side, run by Airflow (`airflow/dags/`) on a Spark standalone cluster. `tripstream_bootstrap` loads whole TLC months into `events_raw` with the replayer's derivation rules. `tripstream_daily` waits for each UTC day to close, then rebuilds its 5-minute metrics from `events_raw` and `events_late`, checks them against what Flink wrote (counts in Postgres `dq_results`), builds hourly and daily rollups, republishes the day to Cassandra, and compacts and expires the Iceberg tables. Data-quality checks (`spark-jobs/src/main/resources/dq/`) gate the rebuild or raise warnings, recorded in `dq_results`.

Prometheus (:9090) scrapes Flink, Redpanda, the replayer, Airflow (through statsd-exporter), `freshness/` (each serving store's newest window) and the Pushgateway, where batch jobs and DQ checks push results. Alert rules are in `deploy/prometheus/rules.yml`; Alertmanager (:9093) posts to `ALERT_WEBHOOK_URL` if it is set when the stack starts. Grafana (:3000, anonymous viewer) provisions `deploy/grafana/tripstream.json`.

Requires Go (version in `producer/go.mod`), JDK 17, Docker and [uv](https://docs.astral.sh/uv/) (for ruff and the DAG tests).

```sh
make tlc-data MONTHS=2025-01,2025-02          # download into data/tlc/ and check tlc-data.lock
make up topic schemas-register iceberg-migrate cassandra-migrate   # the stack; topic, schema, tables
make run-flink                                # submit the zone-metrics job (UI on :8081)
make replay MONTHS=2025-01 SPEED=60           # 60x real time; SPEED=0 is as fast as possible
make replay MONTHS=2025-01 REPLAY_ARGS=-default-disorder   # the disorder profile the job is tuned for
make measure-lateness DAY=2025-01-15          # per-partition lateness of one replayed day
make pg-migrate                               # dq_results and rebuild baselines (Postgres db tripstream)
make backfill START=2025-01-01 END=2025-01-31 # tripstream_daily for those UTC days (Airflow UI on :8080)
make bench-batch                              # bootstrap every month in data/tlc, then one rebuild and maintenance
ALERT_WEBHOOK_URL=https://example.invalid/hook make up   # alerts to a webhook
make test-rules                               # promtool: config check and alert rule unit tests
make lint test test-integration
make test-airflow                             # DAG end to end on the running stack
make down test-failure                        # failure suite on its own copy of the stack (~45 min)
```

Replay metrics are served on `:9464/metrics`. Cleaning counts per month: `bench/results/tlc/cleaning.txt`. Failure and recovery results: `bench/results/failure.txt`. Batch runtimes: `bench/results/batch/`. An alert drill (TaskManager stopped during a replay): `bench/results/alerts.txt`.

Data: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), HVFHV 2025-01 and 2025-02, Uber (HV0003) rows only.
