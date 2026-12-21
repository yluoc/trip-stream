select zone_id, hour_start, requests, pickups, completions, demand_supply_proxy_ratio,
       fare_sum_cents, mean_fare_cents
from {{ source('trips', 'zone_metrics_hourly') }}
