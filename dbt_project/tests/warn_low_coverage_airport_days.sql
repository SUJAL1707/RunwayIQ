-- Coverage monitor (warning only): lists airport-days where too many flights have an
-- unknown origin/destination, or far fewer flights than usual. A warning, not an error – it's a property of the
-- crowd-sourced source data, not a pipeline bug, but we want to see it.
{{ config(severity = 'warn') }}

select airport_icao, flight_date, total_movements, pct_unknown_other_end,
       volume_vs_recent_median
from {{ ref('mart_data_coverage') }}
where is_low_coverage or is_low_volume
