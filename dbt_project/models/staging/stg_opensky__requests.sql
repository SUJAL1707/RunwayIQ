-- One row per OpenSky API call: tells us which airport-days were actually extracted,
-- including calls that returned zero flights (HTTP 404).
select
    flight_date,
    upper(queried_airport)  as airport_icao,
    direction,
    http_status,
    record_count,
    credits_remaining_after,
    extracted_at
from {{ source('opensky', 'opensky_requests') }}
