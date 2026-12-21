select zone_id, hour_start, count(*) as n
from {{ ref('fct_zone_hour') }}
group by 1, 2
having count(*) > 1
