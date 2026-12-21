#!/usr/bin/env bash
# make forecast-report: bench/results/analysis/forecast.txt from the dbt forecast models.
set -euo pipefail

out=bench/results/analysis/forecast.txt
mkdir -p "$(dirname "$out")"
trino() { docker compose exec -T trino trino --output-format=ALIGNED --execute "$1"; }
min_mean=$(sed -n 's/^ *forecast_min_mean_requests: *//p' analytics/dbt_project.yml)

{
  echo "# $(date -u +%FT%TZ)"
  echo "# host: $(lscpu | sed -n 's/^Model name: *//p'), $(nproc) CPUs, $(free -g | awk '/^Mem/{print $2}') GiB RAM, $(uname -r)"
  echo "# models: analytics/models/forecast; one-week-ahead requests per zone-hour, Trino 484"
  echo "# zones counted: mean >= $min_mean requests/hour before the holdout; MAPE over hours with actual > 0"
  echo
  echo "## data"
  trino "SELECT min(hour_start) AS first_hour, max(hour_start) AS last_hour,
           min(holdout_start) AS holdout_start,
           min(hour_start) FILTER (WHERE split = 'validation') AS validation_start,
           count(DISTINCT zone_id) AS zones_forecast
         FROM iceberg.analytics.forecast_zone_hour"
  echo "## eligible zones vs all forecast zones, share of holdout requests they cover"
  trino "SELECT max(zones) AS eligible_zones,
           (SELECT count(DISTINCT zone_id) FROM iceberg.analytics.forecast_zone_hour) AS all_zones,
           round(max(actual_requests) * 1e0 / (SELECT sum(actual) FROM iceberg.analytics.forecast_zone_hour
                                               WHERE split = 'holdout'), 4) AS holdout_request_share
         FROM iceberg.analytics.forecast_accuracy
         WHERE split = 'holdout' AND borough = 'all'"
  for split in holdout validation; do
    echo "## $split, overall and per borough"
    trino "SELECT borough, model, zones, zone_hours, actual_requests,
             round(wape, 4) AS wape, round(mape, 4) AS mape
           FROM iceberg.analytics.forecast_accuracy
           WHERE split = '$split'
           ORDER BY borough = 'all' DESC, borough, wape"
  done
  echo "## verdict (holdout, all eligible zones, WAPE)"
  trino "SELECT CASE WHEN m.wape < least(b1.wape, b2.wape)
                THEN 'weighted_trend beats both baselines'
                ELSE 'weighted_trend does NOT beat both baselines' END AS verdict,
           round(m.wape, 4) AS weighted_trend, round(b1.wape, 4) AS last_week,
           round(b2.wape, 4) AS mean_4w
         FROM iceberg.analytics.forecast_accuracy m
         JOIN iceberg.analytics.forecast_accuracy b1
           ON b1.split = m.split AND b1.borough = m.borough AND b1.model = 'last_week'
         JOIN iceberg.analytics.forecast_accuracy b2
           ON b2.split = m.split AND b2.borough = m.borough AND b2.model = 'mean_4w'
         WHERE m.split = 'holdout' AND m.borough = 'all' AND m.model = 'weighted_trend'"
} | tee "$out"
