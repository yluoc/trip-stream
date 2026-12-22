#!/usr/bin/env bash
# make trino-bench LABEL=<name>: table sizes, then EXPLAIN ANALYZE VERBOSE of each benchmark query
# RUNS times on Trino, into bench/results/trino/<name>/. The queries are the dbt models' compiled
# SQL and the ported batch queries in analytics/analyses, all for BENCH_DAY.
set -euo pipefail

label=${1:?label}
runs=${RUNS:-5}
day=${BENCH_DAY:-2025-02-26}
out=bench/results/trino/$label
compiled=build/dbt/target/compiled/tripstream
models=(fct_zone_hour wait_zone_hour airport_trips_hourly supply_gap_runs forecast_zone_hour)
analyses=(bench_dq_duplicate_event_ids bench_dq_volume_vs_trailing_weekdays bench_parity_check
  bench_oncall_zone_month bench_oncall_trip)

trino() { docker compose exec -T trino trino --output-format=CSV_UNQUOTED "$@"; }

TRINO_HOST=localhost TRINO_PORT=8083 build/dbt-venv/bin/dbt --no-version-check -q compile \
  --project-dir analytics --profiles-dir analytics --target-path ../build/dbt/target \
  --log-path ../build/dbt/logs --vars "{run_date: \"$day\"}" --select "${models[@]}" "${analyses[@]}" >/dev/null

rm -rf "$out"
mkdir -p "$out"
{
  echo "# $(date -u +%FT%TZ) day=$day runs=$runs"
  echo "table,content,files,rows,bytes,avg_file_bytes"
  for t in trips.events_raw trips.events_late trips.zone_metrics_5m trips.zone_metrics_hourly \
    trips.zone_metrics_daily analytics.fct_zone_hour analytics.wait_zone_hour \
    analytics.airport_trips_hourly; do
    trino --execute "SELECT '$t', CASE content WHEN 0 THEN 'data' WHEN 1 THEN 'position_deletes'
        ELSE 'equality_deletes' END, count(*), sum(record_count), sum(file_size_in_bytes),
        CAST(avg(file_size_in_bytes) AS bigint)
      FROM iceberg.${t%.*}.\"${t#*.}\$files\" GROUP BY content ORDER BY content"
  done
} >"$out/tables.csv"

# One stats row per run, summed over every table scan in the plan. wall_ms is the header's
# analysis + planning + execution (queueing and the CLI's own start-up are not the query's).
to_ms='function ms(v) { n = v + 0; u = v; sub(/^[0-9.]+/, "", u);
  return u == "ns" ? n / 1e6 : u == "us" ? n / 1e3 : u == "ms" ? n : u == "s" ? n * 1e3 : u == "m" ? n * 6e4 : n * 3.6e6 }'
to_mb='function mb(v) { n = v + 0; u = v; sub(/^[0-9.]+/, "", u);
  return u == "B" ? n / 1e6 : u == "kB" ? n / 1e3 : u == "MB" ? n : u == "GB" ? n * 1e3 : n * 1e6 }'
echo "query,run,wall_ms,physical_input_mb,splits,data_files,data_manifests,delete_files,scan_planning_ms" >"$out/runs.csv"
for q in "${models[@]}" "${analyses[@]}"; do
  sql=$(cat "$compiled"/{models/*,analyses}/"$q".sql 2>/dev/null || true)
  for r in $(seq "$runs"); do
    raw="$out/$q.$r.txt"
    trino --execute "EXPLAIN ANALYZE VERBOSE $sql" >"$raw"
    awk -v q="$q" -v r="$r" "$to_ms $to_mb"'
      /^Queued:/ { gsub(/,/, ""); wall = ms($4) + ms($6) + ms($8) + ms($10) }
      /Physical input: / { for (i = 1; i <= NF; i++) if ($i == "Physical" && $(i + 1) == "input:") { v = $(i + 2); sub(/,$/, "", v); phys += mb(v) } }
      /, Splits: / { for (i = 1; i <= NF; i++) if ($i == "Splits:") { v = $(i + 1); sub(/,$/, "", v); splits += v } }
      /.dataFiles. = / { split($0, a, "total="); files += a[2] + 0 }
      /.dataManifests. = / { split($0, a, "total="); manifests += a[2] + 0 }
      /.(equalityDeleteFiles|positionalDeleteFiles|deletionVectorFiles). = / { split($0, a, "total="); deletes += a[2] + 0 }
      /.scanPlanningDuration. = / { split($0, a, "duration="); v = a[2]; sub(/}.*/, "", v); planning += ms(v) }
      END { printf "%s,%d,%.0f,%.2f,%d,%d,%d,%d,%.0f\n", q, r, wall, phys, splits, files, manifests, deletes, planning }
    ' "$raw" >>"$out/runs.csv"
    # Keep one plan per query; the other runs differ only in timings, which runs.csv has.
    [[ $r == 1 ]] || rm "$raw"
  done
done

# Median and max wall time per query; scan figures are from the median run.
awk -F, 'NR > 1 { n[$1]++; w[$1, n[$1]] = $3; row[$1, n[$1]] = $0; order[$1] = order[$1] ? order[$1] : ++k; name[k] = $1 }
  END {
    print "query,median_wall_ms,max_wall_ms,physical_input_mb,splits,data_files,data_manifests,delete_files,scan_planning_ms"
    for (j = 1; j <= k; j++) {
      q = name[j]; c = n[q]
      for (a = 1; a <= c; a++) for (b = a + 1; b <= c; b++) if (w[q, b] < w[q, a]) {
        t = w[q, a]; w[q, a] = w[q, b]; w[q, b] = t; t = row[q, a]; row[q, a] = row[q, b]; row[q, b] = t }
      m = int((c + 1) / 2); split(row[q, m], f, ",")
      printf "%s,%s,%s,%s,%s,%s,%s,%s,%s\n", q, w[q, m], w[q, c], f[4], f[5], f[6], f[7], f[8], f[9]
    }
  }' "$out/runs.csv" >"$out/summary.csv"
column -s, -t "$out/summary.csv"
