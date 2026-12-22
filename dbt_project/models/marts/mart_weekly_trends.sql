-- Week-over-week trend per tracked airport (ISO weeks, Monday start, UTC days).
-- Compares AVERAGE daily movements, so partial weeks (start/end of the data) are
-- still comparable; is_complete_week tells you if all 7 days were extracted.
with daily as (
    select airport_icao, flight_date, total_movements
    from {{ ref('mart_data_coverage') }}
    where is_fully_extracted
),

weekly as (
    select
        airport_icao,
        date_trunc('week', flight_date)::date          as week_start,
        count(*)                                       as days_with_data,
        sum(total_movements)                           as total_movements,
        round(avg(total_movements), 1)                 as avg_daily_movements
    from daily
    group by 1, 2
),

with_prev as (
    select
        *,
        lag(week_start) over w           as prev_week_start,
        lag(avg_daily_movements) over w  as prev_avg_daily_movements
    from weekly
    window w as (partition by airport_icao order by week_start)
)

select
    airport_icao,
    week_start,
    days_with_data,
    days_with_data = 7                                   as is_complete_week,
    total_movements,
    avg_daily_movements,
    -- only compare with the immediately preceding week (no gaps)
    case when prev_week_start = week_start - interval 7 day
         then prev_avg_daily_movements end              as prev_week_avg_daily_movements,
    case when prev_week_start = week_start - interval 7 day
         then round((avg_daily_movements - prev_avg_daily_movements)
                    / nullif(prev_avg_daily_movements, 0), 4) end
                                                         as wow_change_pct
from with_prev
