-- Coverage monitor (warning only): lists airport-days where too many flights have an
-- unknown origin/destination. A warning, not an error – it's a property of the
-- crowd-sourced source data, not a pipeline bug, but we want to see it.
{{ config(severity = 'warn') }}

select airport_icao, flight_date, total_movements, pct_unknown_other_end
from {{ ref('mart_data_coverage') }}
where is_low_coverage
