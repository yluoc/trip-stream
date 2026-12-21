select *
from {{ ref('wait_zone_hour') }}
where hour_of_week not between 0 and 167
   or wait_rank_in_borough not between 1 and zones_in_borough
   or wait_p50_rolling_7d_median < 0
