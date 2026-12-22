-- spark-jobs ParityCheck.compare for the run date, in Trino (benchmark only). The stream side
-- is the table itself: the benchmark measures the scans and the join, not a real difference.
WITH rebuilt AS (
  SELECT * FROM {{ source('trips', 'zone_metrics_5m') }}
  WHERE window_start >= {{ run_day() }} AND window_start < {{ run_day(1) }}
),
stream AS (SELECT * FROM rebuilt),
late_windows AS (
  SELECT DISTINCT zone_id, from_unixtime(floor(to_unixtime(event_time) / 300) * 300) AS window_start
  FROM {{ source('trips', 'events_late') }}
  WHERE event_time >= {{ run_day() }} AND event_time < {{ run_day(1) }}
    AND event_type IN ('TripRequested', 'TripStarted', 'TripCompleted')
)
SELECT
  CASE
    WHEN s.zone_id IS NULL AND l.zone_id IS NULL THEN 'rebuild_only_unexplained'
    WHEN s.zone_id IS NULL THEN 'rebuild_only_late'
    WHEN r.zone_id IS NULL THEN 'stream_only_unexplained'
    WHEN r.requests IS NOT DISTINCT FROM s.requests
     AND r.pickups IS NOT DISTINCT FROM s.pickups
     AND r.wait_p50_s IS NOT DISTINCT FROM s.wait_p50_s
     AND r.wait_p90_s IS NOT DISTINCT FROM s.wait_p90_s
     AND r.completions IS NOT DISTINCT FROM s.completions
     AND r.demand_supply_proxy_ratio IS NOT DISTINCT FROM s.demand_supply_proxy_ratio
     AND r.fare_sum_cents IS NOT DISTINCT FROM s.fare_sum_cents
     AND r.mean_fare_cents IS NOT DISTINCT FROM s.mean_fare_cents
     AND r.tips_sum_cents IS NOT DISTINCT FROM s.tips_sum_cents THEN 'match'
    WHEN l.zone_id IS NOT NULL THEN 'differs_late'
    ELSE 'differs_unexplained'
  END AS category,
  count(*) AS windows
FROM rebuilt r
FULL OUTER JOIN stream s ON r.zone_id = s.zone_id AND r.window_start = s.window_start
LEFT JOIN late_windows l
  ON l.zone_id = coalesce(r.zone_id, s.zone_id)
 AND l.window_start = coalesce(r.window_start, s.window_start)
GROUP BY 1
