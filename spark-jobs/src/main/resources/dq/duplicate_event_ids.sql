-- event_ids stored with different contents. Identical copies are expected (a day both
-- bootstrapped and streamed, a duplicate that outlived the stream's dedupe TTL) and the
-- rebuild keeps one; different contents under one id mean two producers disagree.
WITH conflicting AS (
  SELECT event_id FROM (
    SELECT DISTINCT * FROM (SELECT * FROM day_raw UNION ALL SELECT * FROM day_late)
  )
  GROUP BY event_id
  HAVING count(*) > 1
)
SELECT CAST(count(*) AS DOUBLE) AS value, count(*) AS rows FROM conflicting
