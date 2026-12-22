-- Movements per airline (callsign prefix) per tracked airport per UTC day,
-- with each airline's share of that airport-day.
with counts as (
    select
        airport_icao,
        flight_date,
        airline_key,
        any_value(airline_name) as airline_name,
        count(*)                as movements
    from {{ ref('fct_airport_movements') }}
    group by airport_icao, flight_date, airline_key
)

select
    *,
    round(movements / sum(movements) over (partition by airport_icao, flight_date), 4)
        as share_of_airport_day
from counts
