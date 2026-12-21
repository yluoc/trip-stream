-- Share of completed trips whose average speed is outside [1, 100] km/h.
WITH speeds AS (
  SELECT distance_m / duration_s * 3.6 AS kmh
  FROM (SELECT * FROM day_raw UNION SELECT * FROM day_late)
  WHERE event_type = 'TripCompleted'
)
SELECT avg(CAST(kmh < 1 OR kmh > 100 AS DOUBLE)) AS value, count(*) AS rows FROM speeds
