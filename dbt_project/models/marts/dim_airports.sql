-- Airport dimension: every airport in OurAirports, flagged if RunwayIQ tracks it.
-- "Tracked" is derived from the API calls we actually made, so the airport list lives
-- in one place only (extract/config.py).
with tracked as (
    select distinct airport_icao from {{ ref('stg_opensky__requests') }}
)

select
    a.*,
    a.country_code = 'IN'                    as is_indian,
    tracked.airport_icao is not null         as is_tracked
from {{ ref('stg_ourairports__airports') }} as a
left join tracked using (airport_icao)
