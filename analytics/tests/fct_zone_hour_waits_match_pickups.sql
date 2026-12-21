-- The rollup's pickups (from the rebuilt 5-minute rows) and the pickups whose waits this model
-- read from events must be the same events.
select zone_id, hour_start, pickups, waits_counted
from {{ ref('fct_zone_hour') }}
where pickups <> coalesce(waits_counted, 0)
