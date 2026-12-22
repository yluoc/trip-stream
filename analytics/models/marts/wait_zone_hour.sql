{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='day',
    properties={'partitioning': "ARRAY['month(hour_start)']"},
    post_hook=["{{ compact_run_month('hour_start') }}", "{{ expire_snapshots() }}"]
) }}
-- Wait behaviour of each zone-hour of the run's day against its borough and its own past week.
-- Hour of week is New York local time (Monday 00:00 = 0), since rider habits follow the local
-- clock; the 7-day window and "same hour last week" are 168 UTC hours, equal to local hours
-- outside the DST weeks.
with f as (
    select f.zone_id, z.borough, f.hour_start, f.pickups, f.wait_p50_s
    from {{ ref('fct_zone_hour') }} f
    join {{ ref('stg_zones') }} z on z.zone_id = f.zone_id and not z.placeholder
    where f.hour_start >= {{ run_day(-7) }} and f.hour_start < {{ run_day(1) }}
      and f.wait_p50_s is not null
),
windowed as (
    select f.*,
           rank() over (partition by borough, hour_start order by wait_p50_s desc)
               as wait_rank_in_borough,
           count(*) over (partition by borough, hour_start) as zones_in_borough,
           array_sort(array_agg(wait_p50_s) over (
               partition by zone_id order by hour_start
               range between interval '167' hour preceding and current row)) as last_7d
    from f
)
select w.zone_id,
       w.borough,
       w.hour_start,
       date(w.hour_start) as day,
       (day_of_week(w.hour_start at time zone 'America/New_York') - 1) * 24
           + hour(w.hour_start at time zone 'America/New_York') as hour_of_week,
       w.pickups,
       w.wait_p50_s,
       w.wait_rank_in_borough,
       w.zones_in_borough,
       -- Median of the hourly p50s in the 168 hours ending here (fewer where the zone was idle).
       (element_at(w.last_7d, (cardinality(w.last_7d) + 1) / 2)
        + element_at(w.last_7d, cardinality(w.last_7d) / 2 + 1)) / 2e0 as wait_p50_rolling_7d_median,
       prev.wait_p50_s as wait_p50_same_hour_last_week,
       w.wait_p50_s - prev.wait_p50_s as wait_p50_change_vs_last_week
from windowed w
left join f prev
  on prev.zone_id = w.zone_id and prev.hour_start = w.hour_start - interval '7' day
where w.hour_start >= {{ run_day() }}
