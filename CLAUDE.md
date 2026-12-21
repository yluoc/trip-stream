# tripstream

Streaming + batch pipeline over NYC TLC HVFHV (Uber-only) trip events. See README.md for what exists and DESIGN.md for decisions.

## Rules
- Files allowed: code, tests, schemas, migrations, build files, docker-compose.yml, Dockerfiles under docker/, Airflow DAGs, the dbt project, Prometheus rules and Grafana JSON the stack loads, CI workflow, README.md, DESIGN.md, CLAUDE.md, raw benchmark output under bench/results/. Nothing else (no changelogs, ADRs, diagrams, notebooks, example configs, placeholders). Don't create a directory or module before the task that uses it.
- Comments only for what the code can't say: invariants, time/ordering reasoning, why a non-obvious choice was made. No banners, no restating code, no Javadoc on obvious methods.
- No speculative abstractions: an interface with one implementation only when a test needs the seam; no unused config knobs; no dead code or TODOs. Java: records over Lombok, no interface-per-class, no unused Spring profiles.
- Every timestamp in the system is a UTC instant. TLC datetimes are naive America/New_York; convert once at the reader (`tlc.LocalToUTC`, java.time `ofLocal` semantics for DST gaps/overlaps).
- Money is int64/long cents.
- Batch jobs and backfills are idempotent, and a test proves it.
- Test-only behaviour lives behind Go build tags or Java test source sets, never a runtime flag in a production binary. (Replay disorder flags are a tool feature, not test-only.)
- `make lint`, `make test` (no Docker) and `make test-integration` (testcontainers) pass at the end of every task.
- DESIGN.md holds only decisions a reviewer would question, each with the alternative and why it lost. Keep it current and about two pages.
- End every task with stop and report: what changed, commands to verify it, open doubts.

## Commands
- `make tlc-data MONTHS=2025-01,2025-02` downloads into data/tlc/ and checks tlc-data.lock; `make tlc-lock` records new files.
- `make up topic schemas-register` brings up Redpanda, creates trip-events, registers schemas/trip_event.avsc.
- `make replay MONTHS=... SPEED=... REPLAY_ARGS="..."`; `make tlc-report` writes bench/results/tlc/cleaning.txt.
- `make fixture` / `make golden` regenerate producer/internal/tlc/testdata. The golden file is a contract with the Spark bootstrap job; change it only on purpose.
- Go toolchain: version in producer/go.mod; staticcheck is pinned as a go tool.
