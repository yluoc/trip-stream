SHELL := bash
.SHELLFLAGS := -euo pipefail -c

MONTHS ?= 2025-01,2025-02
DAY ?= 2025-01-15
SPEED ?= 0
REPLAY_ARGS ?=
TOPIC ?= trip-events
SUBJECT := trip-events-value
PARTITIONS := 12
RETENTION_MS := 604800000
SCHEMA ?= /schemas/trip_event.avsc

GO := cd producer && go
# Overridable so the compatibility test can point it at its own Redpanda container.
RPK ?= docker compose exec -T redpanda rpk
month_files = $(foreach m,$(subst $(comma), ,$(MONTHS)),../data/tlc/fhvhv_tripdata_$(m).parquet)
comma := ,

GRADLE := ./gradlew -q
# Host-side Python for ruff and the DAG tests: the image's packages under the same constraints.
VENV := build/venv
AIRFLOW_CONSTRAINTS := https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt
PYTEST_VERSION := 9.2.0
PYTEST := AIRFLOW_HOME=$(CURDIR)/build/airflow-home AIRFLOW__CORE__LOAD_EXAMPLES=false \
  $(VENV)/bin/pytest -q -o pythonpath=airflow/dags
COMPOSE_AIRFLOW := docker compose exec -T airflow-scheduler
DBT_VENV := build/dbt-venv

# Host-side addresses of the compose services, for tools run outside the network.
HOST_ARGS := --jdbc-uri jdbc:postgresql://localhost:5432/iceberg_catalog --s3-endpoint http://localhost:9000

.PHONY: lint test test-integration tlc-data tlc-lock tlc-report fixture golden \
        up down topic schemas-register schemas-check replay measure-lateness \
        iceberg-migrate cassandra-migrate pg-migrate run-flink flink-jar spark-jar freshness-jar api-jar test-failure \
        backfill test-airflow bench-batch test-rules zones-load bench-api \
        analytics test-analytics forecast-report trino-bench docs-check

lint: $(VENV)/.installed
	@out=$$(cd producer && gofmt -l .); if [[ -n $$out ]]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi
	$(GO) vet ./...
	$(GO) vet -tags integration ./...
	$(GO) tool staticcheck ./...
	$(GO) tool staticcheck -tags integration ./...
	$(GO) mod tidy -diff
	$(GRADLE) spotlessCheck
	$(VENV)/bin/ruff check --select E,F,W,I,B,UP airflow
	$(VENV)/bin/ruff format --check airflow

test: $(VENV)/.installed $(DBT_VENV)/.installed
	$(GO) test -race ./...
	$(GRADLE) test
	$(PYTEST) airflow/tests/test_dags.py
	$(DBT_VENV)/bin/dbt --no-version-check parse --project-dir analytics --profiles-dir analytics \
	  --target-path ../build/dbt/target --log-path ../build/dbt/logs

$(VENV)/.installed: docker/airflow/requirements.txt
	uv venv -q --allow-existing --python 3.12 $(VENV)
	VIRTUAL_ENV=$(VENV) uv pip install -q -r $< ruff==0.17.8 pytest==$(PYTEST_VERSION) --constraint $(AIRFLOW_CONSTRAINTS)
	touch $@

$(DBT_VENV)/.installed: analytics/requirements.txt
	uv venv -q --allow-existing --python 3.12 $(DBT_VENV)
	VIRTUAL_ENV=$(DBT_VENV) uv pip install -q -r $<
	touch $@

test-integration:
	$(GO) test -race -tags integration -run Integration -count=1 ./...
	$(GRADLE) integrationTest

tlc-data:
	./scripts/tlc-data.sh verify $(MONTHS)

# Records new files in tlc-data.lock. Review the diff before committing it.
tlc-lock:
	./scripts/tlc-data.sh lock $(MONTHS)

tlc-report: tlc-data
	mkdir -p bench/results/tlc
	{ for m in $(subst $(comma), ,$(MONTHS)); do \
	    echo "== $$m"; \
	    (cd producer && go run ./cmd/replay -dry-run -metrics-addr= ../data/tlc/fhvhv_tripdata_$$m.parquet); \
	  done; } > bench/results/tlc/cleaning.txt
	cat bench/results/tlc/cleaning.txt

# Regenerates the fixture from a fixed window; the output is byte-identical
# for the same source file and parquet-go version.
fixture:
	./scripts/tlc-data.sh verify 2025-01
	$(GO) run ./cmd/fixture -src ../data/tlc/fhvhv_tripdata_2025-01.parquet \
	  -out internal/tlc/testdata/fixture.parquet -from 2025-01-15T08:00:00 -to 2025-01-15T08:02:30

golden:
	$(GO) test ./internal/replay -run 'TestGolden|TestDisorderedGolden' -update

# dev-container mode turns topic auto-create on; topics come from `make topic` only.
# The jar directory is bind-mounted into Flink; build it first so Docker
# doesn't create it as root.
up: flink-jar spark-jar freshness-jar api-jar
	docker compose up -d --build --wait
	$(RPK) cluster config set auto_create_topics_enabled false
	# Per-group lag series (redpanda_kafka_consumer_group_lag_*) for the lag alert.
	$(RPK) cluster config set enable_consumer_group_metrics '["group","partition","consumer_lag"]'

down:
	docker compose down

topic:
	$(RPK) topic create $(TOPIC) --if-not-exists -p $(PARTITIONS) -r 1 \
	  -c retention.ms=$(RETENTION_MS) -c compression.type=producer -c cleanup.policy=delete \
	  -c message.timestamp.type=CreateTime
	$(RPK) topic describe $(TOPIC) -p | head -3

# rpk exits 0 for an incompatible schema, so match its verdict line.
# SCHEMA is the path inside the redpanda container.
schemas-check:
	@if $(RPK) registry subject list | grep -qw '$(SUBJECT)'; then \
	  out=$$($(RPK) registry schema check-compatibility $(SUBJECT) --schema $(SCHEMA) --type avro --schema-version latest); \
	  echo "$$out"; grep -qx 'Schema is compatible.' <<<"$$out"; \
	else echo "$(SUBJECT) not registered yet; nothing to check"; fi

schemas-register: schemas-check
	$(RPK) registry schema create $(SUBJECT) --schema /schemas/trip_event.avsc --type avro
	$(RPK) registry compatibility-level set $(SUBJECT) --level BACKWARD

replay:
	$(GO) run ./cmd/replay -schema ../schemas/trip_event.avsc -speed $(SPEED) $(REPLAY_ARGS) $(month_files)

# Replays one real day into a scratch topic twice, without and with the default
# disorder profile, and measures per-partition event-time lateness each time.
measure-lateness: tlc-data
	mkdir -p bench/results/flink
	{ for mode in natural default; do \
	    $(RPK) topic delete lateness-probe >/dev/null 2>&1 || true; \
	    $(MAKE) -s topic TOPIC=lateness-probe >/dev/null; \
	    flag=; [[ $$mode == default ]] && flag=-default-disorder; \
	    echo "== $(DAY), $$mode ordering"; \
	    (cd producer && go run ./cmd/replay -schema ../schemas/trip_event.avsc -topic lateness-probe -metrics-addr= -day $(DAY) $$flag $(month_files)) | tail -3; \
	    (cd producer && go run ./cmd/lateness -topic lateness-probe); \
	  done; } > bench/results/flink/lateness.txt
	$(RPK) topic delete lateness-probe
	cat bench/results/flink/lateness.txt

iceberg-migrate:
	$(GRADLE) :tables:icebergMigrate --args="$(HOST_ARGS)"

pg-migrate:
	for f in postgres/migrations/*.sql; do \
	  echo "$$f"; docker compose exec -T postgres psql -q -U tripstream -d tripstream -v ON_ERROR_STOP=1 < $$f; \
	done

cassandra-migrate:
	for f in cassandra/migrations/*.cql; do \
	  echo "$$f"; docker compose exec -T cassandra cqlsh -f /migrations/$$(basename $$f); \
	done

# The build the failure suite upgrades from through a savepoint: the last
# release whose savepoints must restore into the current job, and whose
# replayer writes the previous event schema.
UPGRADE_FROM ?= ffd2757

# SCENARIO=<test method> runs one scenario, e.g. SCENARIO=upgradeThroughSavepoint.
# The failure suite starts docker-compose.yml itself (on the same host ports),
# so the make-up stack must be down.
test-failure: flink-jar spark-jar
	@if [[ -n "$$(docker compose ps -q)" ]]; then echo "stop the compose stack first (make down)"; exit 1; fi
	./scripts/tlc-data.sh verify 2025-01
	$(GO) build -o ../flink-jobs/build/replay ./cmd/replay
	mkdir -p flink-jobs/build/upgrade-from
	git archive $(UPGRADE_FROM) | tar -x -C flink-jobs/build/upgrade-from
	cd flink-jobs/build/upgrade-from && ./gradlew -q --no-daemon :flink-jobs:shadowJar
	cp flink-jobs/build/upgrade-from/flink-jobs/build/libs/flink-jobs-all.jar flink-jobs/build/libs/upgrade-from.jar
	cd flink-jobs/build/upgrade-from/producer && go build -o ../../replay-upgrade-from ./cmd/replay
	# Four 5-minute slices of the day, two hours apart, one per phase of the schema upgrade.
	mkdir -p flink-jobs/build/evolution
	for h in 06 08 10 12; do \
	  ($(GO) run ./cmd/fixture -src ../data/tlc/fhvhv_tripdata_2025-01.parquet -max-rows 20000 \
	    -out ../flink-jobs/build/evolution/$$h.parquet -from 2025-01-15T$$h:00:00 -to 2025-01-15T$$h:05:00) || exit 1; \
	done
	$(GRADLE) :flink-jobs:failureTest $(if $(SCENARIO),--tests 'tripstream.flink.FailureSuite.$(SCENARIO)')

# promtool from the compose Prometheus image: config check, then the alert rules' unit tests.
PROMTOOL := docker compose run --rm --no-deps -w /etc/prometheus \
  -v ./deploy/prometheus/rules_test.yml:/etc/prometheus/rules_test.yml:ro --entrypoint promtool prometheus
test-rules:
	$(PROMTOOL) check config prometheus.yml
	$(PROMTOOL) test rules rules_test.yml

flink-jar:
	$(GRADLE) :flink-jobs:shadowJar

spark-jar:
	$(GRADLE) :spark-jobs:shadowJar

freshness-jar:
	$(GRADLE) :freshness:shadowJar

api-jar:
	$(GRADLE) :api:bootJar

# Without RATE, the knee search (bench/results/api/knee.txt); with RATE (below the knee), 10-minute
# holds with the metadata cache on and off. Needs the stack, cassandra-migrate, zones-load and the
# streamed days in DAYS of api/src/bench/k6/api.js.
bench-api: api-jar
	./scripts/bench-api.sh $(if $(RATE),steady $(RATE),knee "$(or $(KNEE_RATES),1000 1500 2000 2500 3000 3500 4000)")

# The API creates the zones table (Flyway) when it starts, so this runs after make up.
zones-load:
	./scripts/tlc-data.sh verify 2025-01
	docker compose cp scripts/zones-load.sql postgres:/tmp/zones-load.sql
	docker compose exec -T postgres psql -U tripstream -d zones -v ON_ERROR_STOP=1 \
	  -f /tmp/zones-load.sql < data/tlc/taxi_zone_lookup.csv

# Runs tripstream_daily for UTC days START..END (both inclusive: a scheduled or
# backfill run's logical date is the day it processes). The scheduler runs tasks
# of unpaused DAGs only, so this unpauses it, which also lets catchup schedule
# every day since start_date that has no run yet.
# A backfill ignores the DAG's max_active_runs (its own default is 10): ten Spark drivers
# in the scheduler ran the machine out of memory, and one day already fills the 4-core worker.
backfill:
	@[[ -n "$(START)" && -n "$(END)" ]] || { echo "usage: make backfill START=YYYY-MM-DD END=YYYY-MM-DD"; exit 1; }
	$(COMPOSE_AIRFLOW) airflow dags unpause tripstream_daily
	$(COMPOSE_AIRFLOW) airflow backfill create --dag-id tripstream_daily --from-date $(START) --to-date $(END) \
	  --max-active-runs 1 --reprocess-behavior failed $(if $(CONF),--dag-run-conf '$(CONF)')

# The DAGs' submit settings (airflow/dags/tripstream_spark.py), for runs outside Airflow.
SPARK_SUBMIT := $(COMPOSE_AIRFLOW) spark-submit --master spark://spark-master:7077 --deploy-mode client \
  --class tripstream.spark.Main --driver-memory 1g --executor-memory 3g --executor-cores 4 \
  --total-executor-cores 4 --conf spark.driver.host=airflow-scheduler \
  --conf spark.driver.bindAddress=0.0.0.0 --conf spark.ui.enabled=false /jobs/spark-jobs-all.jar
MACHINE := echo "\# host: $$(lscpu | sed -n 's/^Model name: *//p'), $$(nproc) CPUs, $$(free -g | awk '/^Mem/{print $$2}') GiB RAM, $$(uname -r)"; \
  echo "\# spark: standalone, 1 worker (4 cores, 3g executor), driver 1g in airflow-scheduler; MinIO and Postgres from docker-compose.yml"

# Jobs print one result line each on stdout; Spark's own log (stderr) goes to build/bench-batch.log.
# Bootstraps every month in data/tlc, then rebuilds DAY and runs its maintenance.
bench-batch: spark-jar
	mkdir -p bench/results/batch
	: > build/bench-batch.log
	{ echo "# make bench-batch, $$(date -u +%FT%TZ)"; $(MACHINE); \
	  for f in data/tlc/fhvhv_tripdata_*.parquet; do \
	    t=$$SECONDS; $(SPARK_SUBMIT) bootstrap --files /data/tlc/$$(basename $$f) 2>>build/bench-batch.log; \
	    echo "spark_submit_wall_seconds=$$((SECONDS - t))"; \
	  done; } | tee bench/results/batch/bootstrap.txt
	{ echo "# make bench-batch, $$(date -u +%FT%TZ)"; $(MACHINE); \
	  for cmd in rebuild-day maintenance; do \
	    t=$$SECONDS; $(SPARK_SUBMIT) $$cmd --day $(DAY) 2>>build/bench-batch.log; \
	    echo "$$cmd spark_submit_wall_seconds=$$((SECONDS - t))"; \
	  done; } | tee bench/results/batch/daily.txt

# Needs make up, make iceberg-migrate pg-migrate cassandra-migrate, and no streamed
# data for 2025-01-15 (parity would rightly flag the fixture as unexplained).
# pytest, and pyiceberg's write support for the injected late event, go into the
# running scheduler container only, never the image.
test-airflow: spark-jar
	$(COMPOSE_AIRFLOW) python -m pip install -q pytest==$(PYTEST_VERSION) "pyiceberg[pyiceberg-core]" \
	  --constraint $(AIRFLOW_CONSTRAINTS)
	$(COMPOSE_AIRFLOW) env TRIPSTREAM_STACK=1 python -m pytest -q -p no:cacheprovider \
	  -o pythonpath=/opt/airflow/dags /opt/airflow/tests/test_e2e.py

# dbt build for UTC days START..END (END defaults to START) in order, as tripstream_daily's
# dbt_build runs it; each day needs its rollups. Whole-table models rebuild every time.
analytics:
	@[[ -n "$(START)" ]] || { echo "usage: make analytics START=YYYY-MM-DD [END=YYYY-MM-DD]"; exit 1; }
	d=$(START); while [[ ! "$$d" > "$(or $(END),$(START))" ]]; do \
	  $(COMPOSE_AIRFLOW) /opt/airflow/dbt-venv/bin/dbt build --vars "{run_date: \"$$d\"}" || exit 1; \
	  d=$$(date -u -d "$$d + 1 day" +%F); \
	done

# Rebuilds ANALYTICS_DAY (default 2025-02-10, already processed) twice; nothing may change.
test-analytics:
	$(COMPOSE_AIRFLOW) python -m pip install -q pytest==$(PYTEST_VERSION) "pyiceberg[pyiceberg-core]" \
	  --constraint $(AIRFLOW_CONSTRAINTS)
	$(COMPOSE_AIRFLOW) env TRIPSTREAM_STACK=1 $(if $(ANALYTICS_DAY),ANALYTICS_DAY=$(ANALYTICS_DAY)) \
	  python -m pytest -q -p no:cacheprovider -o pythonpath=/opt/airflow/dags /opt/airflow/tests/test_dbt.py

# bench/results/analysis/forecast.txt from the forecast models (after make analytics).
forecast-report:
	./scripts/forecast-report.sh

docs-check:
	./scripts/docs-check.sh

# Iceberg layout benchmark on Trino into bench/results/trino/$(LABEL); BENCH_DAY and RUNS optional.
trino-bench: $(DBT_VENV)/.installed
	@[[ -n "$(LABEL)" ]] || { echo "usage: make trino-bench LABEL=name"; exit 1; }
	./scripts/trino-bench.sh $(LABEL)

# Submits ZoneMetricsJob to the compose session cluster (detached).
run-flink: flink-jar
	docker compose exec -T jobmanager flink run -d -c tripstream.flink.ZoneMetricsJob /jobs/flink-jobs-all.jar
