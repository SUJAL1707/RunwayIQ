-- One row per arrival/departure at a tracked airport, enriched for analysis.
with movements as (
    select * from {{ ref('int_airport_movements') }}
),

airlines as (
    select * from {{ ref('airline_prefixes') }}
),

airports as (
    select airport_icao, country_code from {{ ref('dim_airports') }}
)

select
    m.flight_id,
    m.airport_icao,
    m.movement_type,
    m.flight_date,
    m.movement_utc,
    m.movement_utc + to_minutes({{ var('ist_offset_minutes') }})    as movement_ist,
    hour(m.movement_utc + to_minutes({{ var('ist_offset_minutes') }})) as hour_ist,
    m.callsign,
    coalesce(m.airline_prefix, 'N/A')                                as airline_key,
    coalesce(al.airline_name,
             case when m.airline_prefix is null then 'Non-airline / unknown'
                  else m.airline_prefix end)                         as airline_name,
    m.other_airport_icao,
    m.other_airport_icao is not null                                 as is_other_end_known,
    case
        when m.other_airport_icao is null then 'unknown'
        when other.country_code = 'IN' then 'domestic'
        else 'international'
    end                                                              as traffic_type
from movements m
left join airlines al using (airline_prefix)
left join airports other on other.airport_icao = m.other_airport_icao
