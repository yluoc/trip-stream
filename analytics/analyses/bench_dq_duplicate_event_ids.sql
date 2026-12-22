-- spark-jobs dq/duplicate_event_ids.sql for the run date, in Trino, for the layout benchmark
-- (scripts/trino-bench.sh); the daily DAG runs the Spark original.
WITH day_events AS (
  SELECT * FROM {{ source('trips', 'events_raw') }}
  WHERE event_time >= {{ run_day() }} AND event_time < {{ run_day(1) }}
  UNION ALL
  SELECT * FROM {{ source('trips', 'events_late') }}
  WHERE event_time >= {{ run_day() }} AND event_time < {{ run_day(1) }}
),
conflicting AS (
  SELECT event_id FROM (SELECT DISTINCT * FROM day_events)
  GROUP BY event_id
  HAVING count(*) > 1
)
SELECT count(*) AS conflicting_ids FROM conflicting
