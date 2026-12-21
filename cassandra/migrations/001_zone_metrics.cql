-- Every statement must be safe to re-run: make cassandra-migrate applies all files in order.
-- One node, so replication factor 1; on a real cluster: NetworkTopologyStrategy, RF 3 per DC.
CREATE KEYSPACE IF NOT EXISTS tripstream
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- A zone's 5-minute series over a time range: one partition per zone and UTC day, newest first.
CREATE TABLE IF NOT EXISTS tripstream.zone_metrics_by_zone (
  zone_id int,
  day date,
  window_start timestamp,
  window_end timestamp,
  requests bigint,
  pickups bigint,
  wait_p50_s int,
  wait_p90_s int,
  completions bigint,
  demand_supply_proxy_ratio double,
  fare_sum_cents bigint,
  mean_fare_cents bigint,
  PRIMARY KEY ((zone_id, day), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);

-- All zones for one window, for ranking: at most ~265 rows per partition.
CREATE TABLE IF NOT EXISTS tripstream.zone_metrics_by_window (
  window_start timestamp,
  zone_id int,
  window_end timestamp,
  requests bigint,
  pickups bigint,
  wait_p50_s int,
  wait_p90_s int,
  completions bigint,
  demand_supply_proxy_ratio double,
  fare_sum_cents bigint,
  mean_fare_cents bigint,
  PRIMARY KEY ((window_start), zone_id)
);
