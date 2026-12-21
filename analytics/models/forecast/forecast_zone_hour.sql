-- One-week-ahead demand (requests) per zone-hour. Every prediction for hour t uses only
-- requests at or before t - 168 h:
--   last_week:      y(t - 1w)
--   mean_4w:        mean of y(t - k w), k = 1..4
--   weighted_trend: (0.4, 0.3, 0.2, 0.1) over y(t - k w), k = 1..4, times the zone's level in
--                   the latest of those weeks over its mean level in all four, clipped to
--                   [0.8, 1.25]. Weights and clip were fixed before looking at the holdout.
-- A zone-hour with no rollup row had no requests: the grid fills it with 0.
-- Holdout: the last 14 days of loaded data. Validation: the hours before it that have 5 weeks
-- of history; nothing here is fitted, it only shows the ranking of models outside the holdout.
with f as (
    select zone_id, hour_start, requests from {{ ref('fct_zone_hour') }}
),
bounds as (
    select min(hour_start) as first_hour,
           date_trunc('day', max(hour_start)) + interval '1' day as data_end
    from f
),
hours as (
    select date_add('hour', h, b.first_hour) as hour_start
    from bounds b
    cross join unnest(sequence(0, date_diff('hour', b.first_hour, b.data_end) - 1)) as t(h)
),
zones as (
    select z.zone_id, z.borough
    from {{ ref('stg_zones') }} z
    where not z.placeholder and z.zone_id in (select zone_id from f)
),
grid as (
    select z.zone_id, z.borough, h.hour_start, coalesce(f.requests, 0) as y
    from zones z
    cross join hours h
    left join f on f.zone_id = z.zone_id and f.hour_start = h.hour_start
),
lagged as (
    select g.*,
           lag(y, 168) over w as y1,
           lag(y, 336) over w as y2,
           lag(y, 504) over w as y3,
           lag(y, 672) over w as y4,
           sum(y) over (w rows between 335 preceding and 168 preceding) as latest_week,
           sum(y) over (w rows between 839 preceding and 168 preceding) as four_weeks,
           count(*) over (w rows between 839 preceding and current row) as history_hours
    from grid g
    window w as (partition by zone_id order by hour_start)
),
predicted as (
    select l.*,
           cast(l.y1 as double) as last_week,
           (l.y1 + l.y2 + l.y3 + l.y4) / 4e0 as mean_4w,
           (0.4e0 * l.y1 + 0.3e0 * l.y2 + 0.2e0 * l.y3 + 0.1e0 * l.y4)
             * least(greatest(coalesce(l.latest_week / nullif(l.four_weeks / 4e0, 0), 1e0), 0.8e0), 1.25e0)
             as weighted_trend
    from lagged l
    where l.history_hours = 840
)
select p.zone_id,
       p.borough,
       p.hour_start,
       case when p.hour_start >= b.data_end - interval '14' day then 'holdout' else 'validation' end
           as split,
       b.data_end - interval '14' day as holdout_start,
       p.y as actual,
       p.last_week,
       p.mean_4w,
       p.weighted_trend
from predicted p
cross join bounds b
