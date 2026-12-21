-- TLC taxi zones, loaded by make zones-load (scripts/zones-load.sql).
CREATE TABLE zones (
  id integer PRIMARY KEY,
  borough text,
  name text,
  service_zone text,
  -- Ids that name no place (264 "Unknown", 265 "Outside of NYC"): no borough.
  placeholder boolean NOT NULL GENERATED ALWAYS AS (borough IS NULL) STORED
);
