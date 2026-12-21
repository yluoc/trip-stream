-- Runs of consecutive hours in which a zone had more than gap_ratio requests per completion
-- (the supply proxy) and at least gap_min_requests requests. Rebuilt whole each run: a run can
-- cross midnight, and the table is small. Islands: in a run of consecutive hours, hour_start
-- minus the row's position within the zone's gap hours is constant.
with gap_hours as (
    select f.zone_id, f.hour_start, f.requests, f.completions, f.demand_supply_proxy_ratio
    from {{ ref('fct_zone_hour') }} f
    join {{ ref('stg_zones') }} z on z.zone_id = f.zone_id and not z.placeholder
    where f.demand_supply_proxy_ratio > {{ var('gap_ratio') }}
      and f.requests >= {{ var('gap_min_requests') }}
),
islands as (
    select *,
           date_add('hour', -row_number() over (partition by zone_id order by hour_start),
                    hour_start) as island
    from gap_hours
)
select zone_id,
       min(hour_start) as run_start,
       max(hour_start) + interval '1' hour as run_end,
       count(*) as hours,
       sum(requests) as requests,
       sum(completions) as completions,
       cast(sum(requests) as double) / nullif(sum(completions), 0) as run_ratio,
       max(demand_supply_proxy_ratio) as peak_hour_ratio
from islands
group by zone_id, island
