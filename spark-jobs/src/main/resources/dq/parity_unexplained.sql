-- Windows where the rebuild and the stream disagree with no late event to explain it.
SELECT CAST(coalesce(sum(count), 0) AS DOUBLE) AS value, coalesce(sum(count), 0) AS rows
FROM parity
WHERE category LIKE '%\_unexplained'
