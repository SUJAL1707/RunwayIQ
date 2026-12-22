-- One row per raw API observation, cleaned and typed.
-- Grain: (flight_id, queried_airport, direction). Not yet deduplicated across endpoints.
with source as (
    select * from {{ source('opensky', 'opensky_flights') }}
),

cleaned as (
    select
        -- A flight = one aircraft (icao24) taking off at one moment (first_seen).
        -- A few arrivals have no first_seen (aircraft only heard on approach); for those
        -- the landing time (last_seen) identifies the flight instead.
        md5(icao24 || '-' || coalesce(cast(first_seen as varchar),
                                      'L' || cast(last_seen as varchar)))  as flight_id,
        lower(trim(icao24))                                     as icao24,
        nullif(upper(trim(callsign)), '')                       as callsign,
        flight_date,
        upper(queried_airport)                                  as queried_airport,
        direction,
        nullif(upper(trim(est_departure_airport)), '')          as departure_airport_icao,
        nullif(upper(trim(est_arrival_airport)), '')            as arrival_airport_icao,
        -- epoch seconds -> naive TIMESTAMP in UTC (independent of the machine's time zone)
        epoch_ms(first_seen * 1000)                             as first_seen_utc,
        epoch_ms(last_seen * 1000)                              as last_seen_utc,
        est_departure_airport_horiz_distance                    as departure_horiz_distance_m,
        est_arrival_airport_horiz_distance                      as arrival_horiz_distance_m,
        extracted_at
    from source
)

select
    *,
    -- Airline ICAO designator: 3 letters followed by a digit (e.g. IGO123 -> IGO).
    -- Callsigns like VTABC are aircraft registrations (private/charter), not airlines.
    case
        when regexp_matches(callsign, '^[A-Z]{3}[0-9]') then left(callsign, 3)
    end                                                         as airline_prefix
from cleaned
