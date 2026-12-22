-- On-call: one zone's raw events per hour and type over the month of the run date.
SELECT date_trunc('hour', event_time) AS hour, event_type, count(*) AS events
FROM {{ source('trips', 'events_raw') }}
WHERE zone_id = 161
  AND event_time >= date_trunc('month', {{ run_day() }})
  AND event_time < date_trunc('month', {{ run_day() }}) + INTERVAL '1' MONTH
GROUP BY 1, 2
