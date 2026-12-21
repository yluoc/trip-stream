select *
from {{ ref('airport_vs_other') }}
where airport_share not between 0 and 1
   or pickup_hour_local not between 0 and 23
   or airport_mean_wait_s < 0 or other_mean_wait_s < 0
   or airport_mean_fare_cents < 0 or other_mean_fare_cents < 0
