-- On-call: every event of one trip, with no time bound (the caller has only the id).
SELECT * FROM {{ source('trips', 'events_raw') }} WHERE trip_id = '2077477d4d84-006585773'
UNION ALL
SELECT * FROM {{ source('trips', 'events_late') }} WHERE trip_id = '2077477d4d84-006585773'
