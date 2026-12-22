-- Flights per directed route per UTC departure day.
-- Only flights where BOTH ends are known (~70% of records – see README), and
-- excluding same-airport "routes" (returns, go-arounds, test flights).
with flights as (
    select *
    from {{ ref('fct_flights') }}
    where is_route_known
      and departure_airport_icao <> arrival_airport_icao
),

airports as (
    select airport_icao, airport_iata, city from {{ ref('dim_airports') }}
)

select
    f.departure_date_utc,
    f.departure_airport_icao                       as origin_icao,
    o.airport_iata                                 as origin_iata,
    o.city                                         as origin_city,
    f.arrival_airport_icao                         as destination_icao,
    d.airport_iata                                 as destination_iata,
    d.city                                         as destination_city,
    coalesce(o.airport_iata, f.departure_airport_icao) || '-'
        || coalesce(d.airport_iata, f.arrival_airport_icao)   as route,
    coalesce(f.is_domestic, false)                 as is_domestic,
    count(*)                                       as flights
from flights f
left join airports o on o.airport_icao = f.departure_airport_icao
left join airports d on d.airport_icao = f.arrival_airport_icao
group by all
