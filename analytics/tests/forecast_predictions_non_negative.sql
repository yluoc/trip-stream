select * from {{ ref('forecast_zone_hour') }}
where actual < 0 or last_week < 0 or mean_4w < 0 or weighted_trend < 0
