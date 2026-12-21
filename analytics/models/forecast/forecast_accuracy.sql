-- WAPE = sum|error| / sum actual; MAPE = mean |error| / actual over hours with actual > 0 (it
-- is undefined at 0). Only zones averaging at least forecast_min_mean_requests requests per hour
-- before the holdout count: below that, most hours are 0-3 requests and one request of error is
-- a third or more of the actual, which says nothing about the model.
with training as (
    select min(hour_start) as first_hour,
           (select max(holdout_start) from {{ ref('forecast_zone_hour') }}) as holdout_start
    from {{ ref('fct_zone_hour') }}
),
eligible as (
    select f.zone_id
    from {{ ref('fct_zone_hour') }} f
    cross join training t
    where f.hour_start < t.holdout_start
    group by f.zone_id, t.first_hour, t.holdout_start
    having sum(f.requests) * 1e0 / date_diff('hour', t.first_hour, t.holdout_start)
        >= {{ var('forecast_min_mean_requests') }}
),
long as (
    select f.split, f.borough, f.zone_id, f.actual, m.model, m.predicted
    from {{ ref('forecast_zone_hour') }} f
    join eligible e on e.zone_id = f.zone_id
    cross join unnest(
        array['last_week', 'mean_4w', 'weighted_trend'],
        array[f.last_week, f.mean_4w, f.weighted_trend]) as m(model, predicted)
),
scoped as (
    select split, 'all' as borough, zone_id, actual, model, predicted from long
    union all
    select split, borough, zone_id, actual, model, predicted from long
)
select split,
       borough,
       model,
       count(distinct zone_id) as zones,
       count(*) as zone_hours,
       sum(actual) as actual_requests,
       sum(abs(actual - predicted)) / nullif(sum(actual), 0) as wape,
       avg(case when actual > 0 then abs(actual - predicted) / actual end) as mape
from scoped
group by split, borough, model
