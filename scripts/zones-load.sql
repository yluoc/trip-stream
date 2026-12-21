-- make zones-load: TLC's taxi_zone_lookup.csv (on stdin) into zones. Re-runnable: an upsert.
-- One rule for the ids that name no place: the CSV's "N/A" and "Unknown" are null, so 264
-- ("Unknown") and 265 ("Outside of NYC") have no borough and are placeholders.
CREATE TEMP TABLE zone_lookup (id integer, borough text, zone text, service_zone text);
\copy zone_lookup FROM pstdin WITH (FORMAT csv, HEADER true)
INSERT INTO zones (id, borough, name, service_zone)
SELECT id,
       NULLIF(NULLIF(borough, 'N/A'), 'Unknown'),
       NULLIF(NULLIF(zone, 'N/A'), 'Unknown'),
       NULLIF(NULLIF(service_zone, 'N/A'), 'Unknown')
FROM zone_lookup
ON CONFLICT (id) DO UPDATE
  SET borough = EXCLUDED.borough, name = EXCLUDED.name, service_zone = EXCLUDED.service_zone;
