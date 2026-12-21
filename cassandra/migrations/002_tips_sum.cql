-- Added while the old job runs; it inserts by column name and ignores the new column.
ALTER TABLE tripstream.zone_metrics_by_zone ADD IF NOT EXISTS tips_sum_cents bigint;
ALTER TABLE tripstream.zone_metrics_by_window ADD IF NOT EXISTS tips_sum_cents bigint;
