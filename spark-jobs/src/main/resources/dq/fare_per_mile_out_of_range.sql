-- Share of completed trips whose base fare per mile is outside [$0.50, $100].
WITH fares AS (
  SELECT base_fare_cents / 100.0 / (distance_m / 1609.344) AS per_mile
  FROM (SELECT * FROM day_raw UNION SELECT * FROM day_late)
  WHERE event_type = 'TripCompleted'
)
SELECT avg(CAST(per_mile < 0.5 OR per_mile > 100 AS DOUBLE)) AS value, count(*) AS rows FROM fares
