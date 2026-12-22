-- Daily arrivals and departures per tracked airport (UTC days).
with coverage as (
    select airport_icao, flight_date, arrivals, departures, total_movements
    from {{ ref('mart_data_coverage') }}
),

by_type as (
    select
        airport_icao,
        flight_date,
        count(*) filter (where traffic_type = 'domestic')       as domestic_movements,
        count(*) filter (where traffic_type = 'international')  as international_movements,
        count(*) filter (where traffic_type = 'unknown')        as unknown_type_movements
    from {{ ref('fct_airport_movements') }}
    group by 1, 2
)

select
    c.airport_icao,
    a.airport_iata,
    a.city,
    c.flight_date,
    c.arrivals,
    c.departures,
    c.total_movements,
    coalesce(t.domestic_movements, 0)       as domestic_movements,
    coalesce(t.international_movements, 0)  as international_movements,
    coalesce(t.unknown_type_movements, 0)   as unknown_type_movements
from coverage c
left join by_type t using (airport_icao, flight_date)
left join {{ ref('dim_airports') }} a using (airport_icao)
