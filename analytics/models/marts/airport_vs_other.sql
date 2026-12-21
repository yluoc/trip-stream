-- Over every loaded day, per New York local pickup hour: the airport share of trips and how
-- airport trips' waits and fares differ from the rest. Means, so per-day sums combine exactly.
with by_class as (
    select pickup_hour_local,
           trip_class in ('airport_pickup', 'airport_dropoff') as airport,
           sum(trips) as trips,
           sum(wait_sum_s) as wait_sum_s,
           sum(fare_sum_cents) as fare_sum_cents,
           sum(distance_sum_m) as distance_sum_m
    from {{ ref('airport_trips_hourly') }}
    group by 1, 2
),
a as (select * from by_class where airport),
o as (select * from by_class where not airport)
select a.pickup_hour_local,
       a.trips as airport_trips,
       o.trips as other_trips,
       cast(a.trips as double) / (a.trips + o.trips) as airport_share,
       cast(a.wait_sum_s as double) / a.trips as airport_mean_wait_s,
       cast(o.wait_sum_s as double) / o.trips as other_mean_wait_s,
       cast(a.wait_sum_s as double) / a.trips - cast(o.wait_sum_s as double) / o.trips
           as wait_diff_s,
       -- Cents, rounded half up as the stream's mean_fare_cents is.
       cast(round(a.fare_sum_cents * 1e0 / a.trips) as bigint) as airport_mean_fare_cents,
       cast(round(o.fare_sum_cents * 1e0 / o.trips) as bigint) as other_mean_fare_cents,
       cast(round(a.fare_sum_cents * 1e0 / a.trips) as bigint)
           - cast(round(o.fare_sum_cents * 1e0 / o.trips) as bigint) as fare_diff_cents,
       a.fare_sum_cents * 1609.344e0 / a.distance_sum_m as airport_fare_cents_per_mile,
       o.fare_sum_cents * 1609.344e0 / o.distance_sum_m as other_fare_cents_per_mile
from a
join o on o.pickup_hour_local = a.pickup_hour_local
