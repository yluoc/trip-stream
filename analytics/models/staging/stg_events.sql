-- Every event the stream or a bootstrap recorded, as the daily rebuild reads them. Copies of an
-- event_id are identical (DQ check duplicate_event_ids blocks the run otherwise), so models
-- dedupe with DISTINCT after filtering on event_time, which this view passes down to both scans.
select event_id, trip_id, event_type, event_time, zone_id, request_time, pickup_zone_id,
       distance_m, duration_s, base_fare_cents, airport_fee_cents, tips_cents
from {{ source('trips', 'events_raw') }}
union all
select event_id, trip_id, event_type, event_time, zone_id, request_time, pickup_zone_id,
       distance_m, duration_s, base_fare_cents, airport_fee_cents, tips_cents
from {{ source('trips', 'events_late') }}
