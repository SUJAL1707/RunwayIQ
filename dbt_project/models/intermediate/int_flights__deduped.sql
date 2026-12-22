-- One row per physical flight.
-- A Delhi -> Mumbai flight is returned twice by OpenSky (Delhi departures AND Mumbai
-- arrivals). Both observations share the same flight_id; keep the most recently
-- extracted one, and remember from which side(s) we saw it.
with observations as (
    select * from {{ ref('stg_opensky__flights') }}
),

seen as (
    select
        flight_id,
        bool_or(direction = 'departure') as seen_at_departure_airport,
        bool_or(direction = 'arrival')   as seen_at_arrival_airport
    from observations
    group by flight_id
),

latest as (
    select *
    from observations
    qualify row_number() over (
        partition by flight_id order by extracted_at desc, direction
    ) = 1
)

select
    latest.flight_id,
    latest.icao24,
    latest.callsign,
    latest.airline_prefix,
    latest.departure_airport_icao,
    latest.arrival_airport_icao,
    latest.first_seen_utc,
    latest.last_seen_utc,
    seen.seen_at_departure_airport,
    seen.seen_at_arrival_airport
from latest
join seen using (flight_id)
