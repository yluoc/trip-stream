-- A run covers exactly its hours, is above the threshold as a whole, and runs of one zone
-- don't overlap.
select r.zone_id, r.run_start
from {{ ref('supply_gap_runs') }} r
where r.hours <> date_diff('hour', r.run_start, r.run_end)
   or r.run_ratio <= {{ var('gap_ratio') }}
   or exists (
       select 1 from {{ ref('supply_gap_runs') }} o
       where o.zone_id = r.zone_id and o.run_start <> r.run_start
         and o.run_start < r.run_end and r.run_start < o.run_end)
