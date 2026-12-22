-- One row per unique flight seen at any tracked airport.
with flights as (
    select * from {{ ref('int_flights__deduped') }}
),

airlines as (
    select * from {{ ref('airline_prefixes') }}
),

airports as (
    select airport_icao, country_code from {{ ref('dim_airports') }}
)

select
    f.flight_id,
    f.icao24,
    f.callsign,
    f.airline_prefix,
    coalesce(al.airline_name,
             case when f.airline_prefix is null then 'Non-airline / unknown'
                  else f.airline_prefix end)                         as airline_name,
    f.departure_airport_icao,
    f.arrival_airport_icao,
    f.first_seen_utc,
    f.last_seen_utc,
    cast(f.first_seen_utc as date)                                   as departure_date_utc,
    date_diff('minute', f.first_seen_utc, f.last_seen_utc)           as observed_minutes,
    f.departure_airport_icao is not null
        and f.arrival_airport_icao is not null                       as is_route_known,
    dep.country_code = 'IN' and arr.country_code = 'IN'              as is_domestic,
    f.seen_at_departure_airport,
    f.seen_at_arrival_airport
from flights f
left join airlines al using (airline_prefix)
left join airports dep on dep.airport_icao = f.departure_airport_icao
left join airports arr on arr.airport_icao = f.arrival_airport_icao
