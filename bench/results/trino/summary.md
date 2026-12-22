# Iceberg layout on Trino 484: what changed and why

Benchmark day 2025-02-26, 5 runs per query (`make trino-bench LABEL=...`, `scripts/trino-bench.sh`). Wall time is Trino's analysis + planning + execution; bytes are physical input; files are data files the scans opened. Queries: compiled dbt models and the ported DQ, parity and on-call queries in `analytics/analyses/`. Table sizes per state are in each directory's `tables.csv`. Single laptop with the rest of the stack running: repeat baselines differed by up to ±15%.

## Kept: compact the dbt tables after each run

| query | before median / max ms | after median / max ms | MB before → after | files before → after | speed-up | change |
|---|---|---|---|---|---|---|
| [fct_zone_hour](before/fct_zone_hour.1.txt) | 504 / 825 | [477 / 492](1-optimize-analytics/fct_zone_hour.1.txt) | 14.99 → 14.99 | 2 → 2 (+0 → 0 delete) | 1.06x | none (reads trips.* only; within noise) |
| [wait_zone_hour](before/wait_zone_hour.1.txt) | 365 / 498 | [321 / 360](1-optimize-analytics/wait_zone_hour.1.txt) | 3.08 → 4.58 | 32 → 2 (+62 → 0 delete) | 1.14x | dbt tables compacted (post-hook) |
| [airport_trips_hourly](before/airport_trips_hourly.1.txt) | 966 / 1030 | [904 / 957](1-optimize-analytics/airport_trips_hourly.1.txt) | 55.84 → 55.84 | 3 → 3 (+0 → 0 delete) | 1.07x | none (reads trips.* only; within noise) |
| [supply_gap_runs](before/supply_gap_runs.1.txt) | 295 / 314 | [228 / 264](1-optimize-analytics/supply_gap_runs.1.txt) | 9.73 → 4.83 | 101 → 2 (+42 → 0 delete) | 1.29x | dbt tables compacted (post-hook) |
| [forecast_zone_hour](before/forecast_zone_hour.1.txt) | 553 / 585 | [483 / 502](1-optimize-analytics/forecast_zone_hour.1.txt) | 38.92 → 19.32 | 404 → 8 (+168 → 0 delete) | 1.14x | dbt tables compacted (post-hook) |
| [bench_dq_duplicate_event_ids](before/bench_dq_duplicate_event_ids.1.txt) | 939 / 1123 | [855 / 1012](1-optimize-analytics/bench_dq_duplicate_event_ids.1.txt) | 25.81 → 25.81 | 1 → 1 (+0 → 0 delete) | 1.10x | none (reads trips.* only; within noise) |
| [bench_dq_volume_vs_trailing_weekdays](before/bench_dq_volume_vs_trailing_weekdays.1.txt) | 1300 / 1377 | [1296 / 1399](1-optimize-analytics/bench_dq_volume_vs_trailing_weekdays.1.txt) | 65.18 → 65.18 | 5 → 5 (+0 → 0 delete) | 1.00x | none (reads trips.* only; within noise) |
| [bench_parity_check](before/bench_parity_check.1.txt) | 227 / 254 | [232 / 261](1-optimize-analytics/bench_parity_check.1.txt) | 1.59 → 1.59 | 2 → 2 (+0 → 0 delete) | 0.98x | none (reads trips.* only; within noise) |
| [bench_oncall_zone_month](before/bench_oncall_zone_month.1.txt) | 200 / 207 | [205 / 210](1-optimize-analytics/bench_oncall_zone_month.1.txt) | 14.91 → 14.91 | 29 → 29 (+0 → 0 delete) | 0.98x | none (reads trips.* only; within noise) |
| [bench_oncall_trip](before/bench_oncall_trip.1.txt) | 236 / 245 | [267 / 339](1-optimize-analytics/bench_oncall_trip.1.txt) | 27.87 → 27.87 | 3 → 3 (+0 → 0 delete) | 0.88x | none (reads trips.* only; within noise) |

The dbt incremental models (delete+insert per day) had left 101 data files and 42 position-delete files each, 100 KB on average. `ALTER TABLE ... EXECUTE optimize` on the run's month plus `expire_snapshots` now run as post-hooks (`analytics/macros/compact_run_month.sql`).

## Tried and reverted

- **Bloom filter on `events_raw.trip_id`** ([2-bloom-trip-id](2-bloom-trip-id/summary.csv)): no change (238 vs 236 ms, 27.9 MB both). trip_id is `<file hash>-<row index>`, so min/max stats already prune to the trip's own day; that day is one 29 MB row group which does contain the trip, so the filter can't skip it.
- **8 MB row groups instead of 32 MB** ([run 1](3-row-group-8mb/summary.csv), [run 2](3-row-group-8mb-rerun/summary.csv)): more splits per day file helped single-day scans (fct_zone_hour 477 → 382–411 ms) but the 5-day volume check got slower twice (1,296 → 1,745–1,922 ms) and bytes grew 3–7%.
- **Not tried: `bucket(zone_id)` partition evolution.** The zone-over-a-month query already reads 14.9 of 857 MB in 200 ms through the zone sort and Parquet column indexes; 16 buckets would multiply the stream's files per checkpoint by 16 for that.
- **Manifests**: at most 8 per query and ≤ 2 ms of scan planning on compacted tables, nothing to gain from `rewrite_manifests` beyond what daily maintenance already does.

## Streamed day before and after compaction (cadence)

Feb 26 deleted, then replayed at 60x with the default disorder and 1 s checkpoints, i.e. one commit per 60 s of event time, as production at 1x. One run each ([uncompacted](4-streamed-day-uncompacted/), [after the daily maintenance](5-streamed-day-compacted/)); Feb 27's spill-over stayed uncompacted in both.

| query | uncompacted ms | compacted ms | files | delete files | scan planning ms |
|---|---|---|---|---|---|
| fct_zone_hour | 3935 | 1500 | 6631 → 6 | 0 → 0 | 2663 → 8 |
| wait_zone_hour | 1196 | 951 | 2 → 2 | 0 → 0 | 22 → 22 |
| airport_trips_hourly | 8390 | 2188 | 13198 → 11 | 0 → 0 | 9744 → 17 |
| supply_gap_runs | 601 | 456 | 2 → 2 | 0 → 0 | 13 → 11 |
| forecast_zone_hour | 1478 | 913 | 8 → 8 | 0 → 0 | 41 → 41 |
| bench_dq_duplicate_event_ids | 12603 | 2308 | 7943 → 5 | 0 → 0 | 8736 → 5 |
| bench_dq_volume_vs_trailing_weekdays | 12628 | 2480 | 7947 → 9 | 0 → 0 | 7961 → 4 |
| bench_parity_check | 5647 | 568 | 4451 → 6 | 2304 → 0 | 4777 → 3 |
| bench_oncall_zone_month | 4560 | 454 | 6034 → 259 | 0 → 0 | 2690 → 9 |
| bench_oncall_trip | 611 | 441 | 3 → 3 | 0 → 0 | 63 → 4 |

A streamed day is ~5,800 events_raw files of ~11 KB and ~1,150 zone_metrics_5m files with 1,150 equality-delete files. Uncompacted, the day's batch queries are 2.6–5.5x slower, mostly split planning and per-file opens, and parity (which reads 5m with 2,304 pending deletes) is 5.6 s vs 0.6 s. Nothing reads Iceberg for an open day except the freshness probe (manifest bounds only), and the daily run compacts right after the rebuild, so daily compaction stays; an hourly one would add a Spark job per hour for no reader.
