-- Data quality / coverage per tracked airport per UTC day.
-- Built from the API request log, so a day that returned zero flights still shows up.
with requests as (
    select
        airport_icao,
        flight_date,
        count(*)                       as api_calls,
        sum(record_count)              as records_returned
    from {{ ref('stg_opensky__requests') }}
    group by 1, 2
),

movements as (
    select
        airport_icao,
        flight_date,
        count(*) filter (where movement_type = 'arrival')                          as arrivals,
        count(*) filter (where movement_type = 'departure')                        as departures,
        count(*) filter (where movement_type = 'arrival' and not is_other_end_known)
                                                                                    as arrivals_unknown_origin,
        count(*) filter (where movement_type = 'departure' and not is_other_end_known)
                                                                                    as departures_unknown_destination
    from {{ ref('fct_airport_movements') }}
    group by 1, 2
),

joined as (
    select
        r.airport_icao,
        r.flight_date,
        r.api_calls,
        r.api_calls = 2                                         as is_fully_extracted,
        coalesce(m.arrivals, 0)                                 as arrivals,
        coalesce(m.departures, 0)                               as departures,
        coalesce(m.arrivals_unknown_origin, 0)                  as arrivals_unknown_origin,
        coalesce(m.departures_unknown_destination, 0)           as departures_unknown_destination
    from requests r
    left join movements m using (airport_icao, flight_date)
),

scored as (
    select
        *,
        arrivals + departures                                                  as total_movements,
        round(arrivals_unknown_origin / nullif(arrivals, 0), 4)                as pct_arrivals_unknown_origin,
        round(departures_unknown_destination / nullif(departures, 0), 4)       as pct_departures_unknown_destination,
        round((arrivals_unknown_origin + departures_unknown_destination)
              / nullif(arrivals + departures, 0), 4)                           as pct_unknown_other_end,
        coalesce(
            (arrivals_unknown_origin + departures_unknown_destination)
                / nullif(arrivals + departures, 0) > {{ var('coverage_warn_unknown_share') }},
            true
        )                                                                      as is_low_coverage
    from joined
),

-- Volume check: the day's movements vs the same airport's median over the 7 days before AND
-- after it (the current day excluded). Catches coverage gaps that unknown-share can't see,
-- e.g. local receivers being offline (Ahmedabad returned ~50 flights/day on 9-12 Dec and ~100
-- on 23 Dec, against a usual ~280). Looking both ways matters for the first days of history,
-- which have nothing before them. (The extractor's live gate can only look backwards.)
with_baseline as (
    select
        *,
        median(total_movements) over w7    as recent_median_movements,
        count(*) over w7                   as baseline_days
    from scored
    window w7 as (partition by airport_icao order by flight_date
                  rows between 7 preceding and 7 following exclude current row)
)

select
    * exclude (baseline_days),
    case when baseline_days >= 3
         then round(total_movements / nullif(recent_median_movements, 0), 4)
    end                                                                    as volume_vs_recent_median,
    coalesce(baseline_days >= 3
             and total_movements < {{ var('low_volume_ratio') }} * recent_median_movements,
             false)                                                        as is_low_volume
from with_baseline
