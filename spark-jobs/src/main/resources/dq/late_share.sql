-- Share of the day's distinct events that reached the stream past the allowed lateness L.
WITH ids AS (
  SELECT event_id, max(late) AS late FROM (
    SELECT event_id, false AS late FROM day_raw UNION ALL SELECT event_id, true FROM day_late
  ) GROUP BY event_id
)
SELECT avg(CAST(late AS DOUBLE)) AS value, count(*) AS rows FROM ids
