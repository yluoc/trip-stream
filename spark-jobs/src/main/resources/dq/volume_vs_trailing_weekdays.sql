-- Distinct events on the day over the mean of the same weekday in each of the four weeks
-- before. Null (not evaluated) unless all four of those days have data.
WITH trailing_days AS (
  SELECT day, count(DISTINCT event_id) AS n FROM trailing GROUP BY day
),
today AS (
  SELECT count(DISTINCT event_id) AS n FROM (
    SELECT event_id FROM day_raw UNION ALL SELECT event_id FROM day_late
  )
)
SELECT
  CASE WHEN (SELECT count(*) FROM trailing_days) = 4
    THEN (SELECT n FROM today) / (SELECT avg(n) FROM trailing_days)
  END AS value,
  (SELECT n FROM today) AS rows
