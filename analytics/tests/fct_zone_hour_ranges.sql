select *
from {{ ref('fct_zone_hour') }}
where requests < 0 or pickups < 0 or completions < 0
   or demand_supply_proxy_ratio < 0
   or wait_p50_s < 0 or wait_p50_s > wait_p90_s
   or hour_start <> date_trunc('hour', hour_start)
   or day <> date(hour_start)
