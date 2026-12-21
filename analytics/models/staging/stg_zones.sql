-- Newark (EWR, its own service zone) counts as an airport with JFK and LaGuardia.
select id as zone_id, borough, name as zone_name, service_zone, placeholder,
       coalesce(service_zone in ('Airports', 'EWR'), false) as is_airport
from {{ source('zones', 'zones') }}
