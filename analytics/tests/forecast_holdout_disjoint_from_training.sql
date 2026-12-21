-- Every holdout hour is at or after the holdout start, every validation (training-window) hour
-- before it, and no zone-hour is in both. Predictions read only hours at least a week back, so
-- a holdout hour in its second week reads its first week's actuals, as a weekly forecast would.
with f as (select * from {{ ref('forecast_zone_hour') }})
select 'misplaced' as problem, zone_id, hour_start from f
where (split = 'holdout' and hour_start < holdout_start)
   or (split = 'validation' and hour_start >= holdout_start)
union all
select 'in both', zone_id, hour_start from f
group by zone_id, hour_start
having count(distinct split) > 1
union all
-- Empty until 5 weeks of history are loaded; after that the holdout is the last 14 days.
select 'holdout not 14 days', null, null from f
having count(*) > 0
   and (count_if(split = 'holdout') = 0
        or date_diff('day', min(holdout_start), max(hour_start)) <> 13)
