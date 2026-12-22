-- Every airport we query must exist in the OurAirports reference table,
-- otherwise names/cities/domestic flags would silently be null.
select distinct r.airport_icao
from {{ ref('stg_opensky__requests') }} r
left join {{ ref('dim_airports') }} a using (airport_icao)
where a.airport_icao is null
