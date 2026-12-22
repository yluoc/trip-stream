-- spark-jobs dq/volume_vs_trailing_weekdays.sql for the run date, in Trino (benchmark only).
WITH events AS (
  SELECT event_id, event_time FROM {{ source('trips', 'events_raw') }}
  UNION ALL
  SELECT event_id, event_time FROM {{ source('trips', 'events_late') }}
),
days AS (
  SELECT date(event_time) AS day, count(DISTINCT event_id) AS n
  FROM events
  WHERE (event_time >= {{ run_day() }} AND event_time < {{ run_day(1) }})
  {%- for w in range(1, 5) %}
     OR (event_time >= {{ run_day(-7 * w) }} AND event_time < {{ run_day(-7 * w + 1) }})
  {%- endfor %}
  GROUP BY 1
)
SELECT
  max(n) FILTER (WHERE day = date '{{ var("run_date") }}')
    * 1e0 / avg(n) FILTER (WHERE day < date '{{ var("run_date") }}') AS value
FROM days
