{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='day',
    properties={'partitioning': "ARRAY['month(hour_start)']"},
    post_hook=["{{ compact_run_month('hour_start') }}", "{{ expire_snapshots() }}"]
) }}
-- One run replaces its UTC day. Counts and the supply proxy come from the rollup of the rebuilt
-- 5-minute rows; wait percentiles, which the rollup can't carry, from the day's pickups with the
-- stream's definition (pickup event_time - request_time, whole seconds, nearest rank) and zone.
with pickups as (
    select distinct event_id, zone_id, event_time,
           date_diff('millisecond', request_time, event_time) / 1000 as wait_s
    from {{ ref('stg_events') }}
    where event_type = 'TripStarted'
      and event_time >= {{ run_day() }} and event_time < {{ run_day(1) }}
),
waits as (
    select zone_id, date_trunc('hour', event_time) as hour_start,
           array_sort(array_agg(wait_s)) as w
    from pickups
    group by 1, 2
),
hourly as (
    select * from {{ ref('stg_zone_metrics_hourly') }}
    where hour_start >= {{ run_day() }} and hour_start < {{ run_day(1) }}
)
select h.zone_id,
       h.hour_start,
       date(h.hour_start) as day,
       h.requests,
       h.pickups,
       h.completions,
       h.demand_supply_proxy_ratio,
       element_at(w.w, greatest(cast(ceil(0.5e0 * cardinality(w.w)) as integer), 1)) as wait_p50_s,
       element_at(w.w, greatest(cast(ceil(0.9e0 * cardinality(w.w)) as integer), 1)) as wait_p90_s,
       cardinality(w.w) as waits_counted,
       h.fare_sum_cents
from hourly h
left join waits w on w.zone_id = h.zone_id and w.hour_start = h.hour_start
