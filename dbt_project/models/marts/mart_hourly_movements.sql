-- Movements per tracked airport per local hour (IST) per UTC day.
-- The dashboard averages over days to find the busiest hours.
select
    airport_icao,
    flight_date,
    hour_ist,
    movement_type,
    count(*) as movements
from {{ ref('fct_airport_movements') }}
group by all
