-- Reconciliation: for every API call, the number of movements in the warehouse must
-- equal the number of records the API returned. Catches lost or duplicated rows
-- anywhere between extraction and the fact table. Returns failing rows.
with expected as (
    select airport_icao, flight_date, direction as movement_type, record_count
    from {{ ref('stg_opensky__requests') }}
),

actual as (
    select airport_icao, flight_date, movement_type, count(*) as movements
    from {{ ref('fct_airport_movements') }}
    group by all
)

select e.*, coalesce(a.movements, 0) as movements
from expected e
left join actual a using (airport_icao, flight_date, movement_type)
where e.record_count <> coalesce(a.movements, 0)
