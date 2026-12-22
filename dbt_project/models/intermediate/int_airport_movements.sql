-- One row per movement (an arrival or a departure) at a tracked airport.
-- This is exactly what each API observation represents, so it is built from staging,
-- deduplicated on (flight, airport, movement type).
with observations as (
    select * from {{ ref('stg_opensky__flights') }}
)

select
    flight_id,
    queried_airport                                         as airport_icao,
    direction                                               as movement_type,
    flight_date,                                            -- UTC day the API was queried for
    callsign,
    airline_prefix,
    case direction when 'departure' then first_seen_utc else last_seen_utc end
                                                            as movement_utc,
    -- the airport at the *other* end of the flight (destination for departures,
    -- origin for arrivals); null when OpenSky could not determine it
    case direction
        when 'departure' then arrival_airport_icao
        else departure_airport_icao
    end                                                     as other_airport_icao
from observations
qualify row_number() over (
    partition by flight_id, queried_airport, direction order by extracted_at desc
) = 1
