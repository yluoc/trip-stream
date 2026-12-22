{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='day',
    properties={'partitioning': "ARRAY['month(day)']"},
    post_hook=["{{ compact_run_month('day', is_date=true) }}", "{{ expire_snapshots() }}"]
) }}
-- Trips completed on the run's UTC day, by New York local pickup hour and whether they start or
-- end at an airport (an airport pickup wins over an airport dropoff). A trip needs its
-- TripStarted for the wait; that is at most a day before its completion.
with completed as (
    select distinct event_id, trip_id, zone_id as dropoff_zone_id, pickup_zone_id, distance_m,
           base_fare_cents, airport_fee_cents
    from {{ ref('stg_events') }}
    where event_type = 'TripCompleted'
      and event_time >= {{ run_day() }} and event_time < {{ run_day(1) }}
),
started as (
    select distinct event_id, trip_id, event_time as pickup_time,
           date_diff('millisecond', request_time, event_time) / 1000 as wait_s
    from {{ ref('stg_events') }}
    where event_type = 'TripStarted'
      and event_time >= {{ run_day(-1) }} and event_time < {{ run_day(1) }}
),
trips as (
    select hour(s.pickup_time at time zone 'America/New_York') as pickup_hour_local,
           case when pz.is_airport then 'airport_pickup'
                when dz.is_airport then 'airport_dropoff'
                else 'non_airport' end as trip_class,
           s.wait_s, c.distance_m, c.base_fare_cents
    from completed c
    join started s on s.trip_id = c.trip_id
    join {{ ref('stg_zones') }} pz on pz.zone_id = c.pickup_zone_id
    join {{ ref('stg_zones') }} dz on dz.zone_id = c.dropoff_zone_id
)
select date({{ run_day() }}) as day,
       pickup_hour_local,
       trip_class,
       count(*) as trips,
       sum(wait_s) as wait_sum_s,
       sum(base_fare_cents) as fare_sum_cents,
       sum(cast(distance_m as bigint)) as distance_sum_m
from trips
group by 2, 3
