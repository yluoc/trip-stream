-- Events missing a field the event contract requires for their type.
WITH bad AS (
  SELECT * FROM (SELECT * FROM day_raw UNION ALL SELECT * FROM day_late)
  WHERE event_id IS NULL OR trip_id IS NULL OR event_type IS NULL OR event_time IS NULL
    OR zone_id IS NULL
    OR event_type NOT IN ('TripRequested', 'DriverArrived', 'TripStarted', 'TripCompleted')
    OR (event_type = 'TripStarted' AND request_time IS NULL)
    OR (event_type = 'TripCompleted' AND (
      pickup_zone_id IS NULL OR distance_m IS NULL OR duration_s IS NULL
      OR base_fare_cents IS NULL OR tolls_cents IS NULL OR congestion_surcharge_cents IS NULL
      OR cbd_congestion_fee_cents IS NULL OR airport_fee_cents IS NULL OR tips_cents IS NULL
      OR driver_pay_cents IS NULL))
)
SELECT CAST(count(*) AS DOUBLE) AS value, count(*) AS rows FROM bad
