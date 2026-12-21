-- Share of pickups whose wait (request to pickup) is outside [0 s, 1 h].
WITH waits AS (
  SELECT unix_timestamp(event_time) - unix_timestamp(request_time) AS wait_s
  FROM (SELECT * FROM day_raw UNION SELECT * FROM day_late)
  WHERE event_type = 'TripStarted'
)
SELECT avg(CAST(wait_s < 0 OR wait_s > 3600 AS DOUBLE)) AS value, count(*) AS rows FROM waits
