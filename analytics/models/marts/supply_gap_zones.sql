-- Zones ranked by how long their supply gaps last. Single-hour runs are noise more often than
-- shortage, so a zone's gap hours count runs of 2 hours or more.
with runs as (
    select * from {{ ref('supply_gap_runs') }} where hours >= 2
)
select r.zone_id,
       z.borough,
       z.zone_name,
       count(*) as runs,
       sum(r.hours) as gap_hours,
       max(r.hours) as longest_run_hours,
       approx_percentile(r.hours, 0.5) as median_run_hours,
       cast(sum(r.requests) as double) / sum(r.completions) as ratio_in_gaps,
       rank() over (order by sum(r.hours) desc) as gap_rank
from runs r
join {{ ref('stg_zones') }} z on z.zone_id = r.zone_id
group by r.zone_id, z.borough, z.zone_name
