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
RPK := docker compose exec -T redpanda rpk
month_files = $(foreach m,$(subst $(comma), ,$(MONTHS)),../data/tlc/fhvhv_tripdata_$(m).parquet)
comma := ,

GRADLE := ./gradlew -q
# Host-side addresses of the compose services, for tools run outside the network.
HOST_ARGS := --jdbc-uri jdbc:postgresql://localhost:5432/iceberg_catalog --s3-endpoint http://localhost:9000

.PHONY: lint test test-integration tlc-data tlc-lock tlc-report fixture golden \
        up down topic schemas-register schemas-check replay measure-lateness \
        iceberg-migrate cassandra-migrate run-flink flink-jar test-failure

lint:
	@out=$$(cd producer && gofmt -l .); if [[ -n $$out ]]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi
	$(GO) vet ./...
	$(GO) vet -tags integration ./...
	$(GO) tool staticcheck ./...
	$(GO) tool staticcheck -tags integration ./...
	$(GO) mod tidy -diff
	$(GRADLE) spotlessCheck

test:
	$(GO) test -race ./...
	$(GRADLE) test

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
up: flink-jar
	docker compose up -d --build --wait
	$(RPK) cluster config set auto_create_topics_enabled false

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
	$(GRADLE) :flink-jobs:icebergMigrate --args="$(HOST_ARGS)"

cassandra-migrate:
	for f in cassandra/migrations/*.cql; do \
	  echo "$$f"; docker compose exec -T cassandra cqlsh -f /migrations/$$(basename $$f); \
	done

# The build the failure suite upgrades from through a savepoint: the last
# release whose savepoints must restore into the current job.
UPGRADE_FROM ?= fd7489688cab

# SCENARIO=<test method> runs one scenario, e.g. SCENARIO=upgradeThroughSavepoint.
# The failure suite starts docker-compose.yml itself (on the same host ports),
# so the make-up stack must be down.
test-failure: flink-jar
	@if [[ -n "$$(docker compose ps -q)" ]]; then echo "stop the compose stack first (make down)"; exit 1; fi
	./scripts/tlc-data.sh verify 2025-01
	$(GO) build -o ../flink-jobs/build/replay ./cmd/replay
	mkdir -p flink-jobs/build/upgrade-from
	git archive $(UPGRADE_FROM) | tar -x -C flink-jobs/build/upgrade-from
	cd flink-jobs/build/upgrade-from && ./gradlew -q --no-daemon :flink-jobs:shadowJar
	cp flink-jobs/build/upgrade-from/flink-jobs/build/libs/flink-jobs-all.jar flink-jobs/build/libs/upgrade-from.jar
	$(GRADLE) :flink-jobs:failureTest $(if $(SCENARIO),--tests 'tripstream.flink.FailureSuite.$(SCENARIO)')

flink-jar:
	$(GRADLE) :flink-jobs:shadowJar

# Submits ZoneMetricsJob to the compose session cluster (detached).
run-flink: flink-jar
	docker compose exec -T jobmanager flink run -d -c tripstream.flink.ZoneMetricsJob /jobs/flink-jobs-all.jar
