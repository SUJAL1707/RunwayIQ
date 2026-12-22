-- Global airport reference data, trimmed to the columns we use.
select
    upper(ident)                     as airport_icao,
    nullif(iata_code, '')            as airport_iata,
    name                             as airport_name,
    municipality                     as city,
    iso_country                      as country_code,
    iso_region                       as region_code,
    type                             as airport_type,
    cast(latitude_deg as double)     as latitude,
    cast(longitude_deg as double)    as longitude
from {{ source('ourairports', 'ourairports_airports') }}
where ident is not null
