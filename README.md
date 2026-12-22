# RunwayIQ

A batch ELT pipeline for flight traffic at major Indian airports, built entirely on free tools.

> 🚧 Work in progress. Architecture diagram, setup steps and screenshots are coming in later phases.

## What it does

Pulls daily arrivals and departures from the [OpenSky Network](https://opensky-network.org) API,
lands the raw JSON, loads it into DuckDB, and transforms it with dbt into marts that answer:

- Daily arrivals / departures per airport
- Busiest routes between Indian airports
- Busiest hours of the day
- Airline share (by callsign prefix)
- Week-over-week trends
- Data coverage per airport per day (how complete the data is)

**Airports tracked:** Delhi (VIDP), Mumbai (VABB), Bengaluru (VOBL), Chennai (VOMM), Kolkata (VECC),
Ahmedabad (VAAH), Kochi (VOCI).

## Stack

| Layer | Tool |
|---|---|
| Source | OpenSky Network REST API (OAuth2 client credentials) |
| Reference data | OurAirports airports CSV |
| Storage | DuckDB |
| Transform | dbt-core + dbt-duckdb |
| Orchestration | Apache Airflow (local, `airflow standalone`) |
| Dashboard | Streamlit |

## Project structure

```
extract/       Python extraction + loading (OpenSky -> raw JSON -> DuckDB)
dbt_project/   dbt models: staging -> intermediate -> marts, tests, docs
dags/          Airflow DAG
dashboard/     Streamlit app
tests/         pytest unit tests
scripts/       One-off utilities (e.g. the Phase 0 data-coverage check)
data/          Local raw JSON + DuckDB file (gitignored)
```

## Data coverage & limitations

OpenSky is a crowd-sourced network: volunteers run ADS-B receivers that pick up signals
broadcast by aircraft. A flight is only assigned to an airport if a receiver hears the aircraft
near that airport, so coverage depends on where receivers happen to be. Before building
anything, a data check (`scripts/phase0_data_check.py`) was run over 3 days (18–20 Dec 2026).
Findings:

- **Pune (VAPO) and Hyderabad (VOHS) are effectively not covered.** OpenSky returned about
  5 flights/day for Pune and none for Hyderabad. Pune and Hyderabad also never appeared as the
  origin of flights arriving in Delhi. Both airports were dropped from the pipeline and
  replaced by Ahmedabad (VAAH, ~256 flights/day) and Kochi (VOCI, ~191 flights/day), which a
  follow-up check showed are well covered.
- **Mumbai (VABB) is only partially covered.** OpenSky returned about 620 flights/day, which is
  roughly 65% of Mumbai's typical traffic (by approximate public estimates). Mumbai is kept,
  but its absolute numbers undercount and are best used for trends, not totals.
- **Busiest-routes analysis only uses flights where both ends are known.** Across all records,
  about 70% of flights have both an estimated origin and destination airport. The rest have
  one end unknown (usually because the other airport has poor receiver coverage), so route
  rankings are based on that ~70% subset.
- **Coverage differs a lot by airport.** In the first days of data, the share of flights with an
  unknown other end ranged from ~16% (Kochi) to ~40% (Delhi). Delhi's numbers are high in
  absolute terms, but a large part of its flights come from or go to poorly covered airports.
- **A few arrivals have no take-off time.** OpenSky only heard them on approach, so they count
  as arrivals but never appear in routes.
- **Daily numbers use UTC days** (the unit OpenSky is queried in), i.e. 05:30–05:30 IST.
  Busiest-hour analysis is in local time (IST).
- Coverage is tracked inside the pipeline itself: a data-quality model reports the share of
  flights with an unknown origin/destination per airport per day, and the dashboard shows it.

## API credit budget

OpenSky gives registered users 4,000 API credits per day; each airport-day request on the
flights endpoints costs 30 credits. The daily run (7 airports × arrivals + departures = 14 calls)
uses 420 credits. Backfills are throttled and read the `X-Rate-Limit-Remaining` header
after every call, stopping before the daily limit is reached.

## Extract & load

```bash
# 1. Extract: one raw JSON file per (UTC day, airport, direction)
python -m extract.extract_flights --date 2026-12-20
python -m extract.extract_flights --start 2026-12-01 --end 2026-12-20   # backfill

# 2. Load raw JSON into DuckDB (raw.opensky_flights, raw.opensky_requests)
python -m extract.load_raw --date 2026-12-20      # or --start/--end, or --all

# 3. Load the OurAirports reference table (raw.ourairports_airports)
python -m extract.load_airports                    # --refresh to re-download
```

- **Idempotent:** raw files are overwritten atomically; the loader deletes and re-inserts each
  (day, airport, direction) slice in one transaction. Re-running a day never duplicates rows.
- **Credit-aware:** the extractor prints the planned credit cost up front, logs remaining credits
  after every call, and stops before dropping below a safety buffer (exit code 2). Existing files
  are skipped, so re-running an interrupted backfill the next day resumes where it stopped.
- **Raw contains each flight up to twice:** a Delhi→Mumbai flight appears in Delhi's departures
  *and* Mumbai's arrivals. Raw keeps both on purpose; dbt staging deduplicates.

## Transform (dbt)

```bash
cd dbt_project
dbt deps                 # install dbt_utils (first time only)
dbt build                # seed + run models + run all tests, in dependency order
dbt docs generate && dbt docs serve   # browse lineage + column docs at localhost:8080
```

| Layer | Models | Materialization |
|---|---|---|
| Staging | `stg_opensky__flights`, `stg_opensky__requests`, `stg_ourairports__airports` | view |
| Intermediate | `int_flights__deduped` (one row per flight), `int_airport_movements` | view |
| Marts | `dim_airports`, `fct_flights`, `fct_airport_movements`, `mart_daily_airport_traffic`, `mart_routes_daily`, `mart_hourly_movements`, `mart_airline_share_daily`, `mart_weekly_trends`, `mart_data_coverage` | table |
| Seed | `airline_prefixes` (ICAO callsign prefix → airline name) | table |

Tests include uniqueness of every mart grain, accepted ranges for percentages and hours,
relationships to the airport dimension, a **dbt unit test** for callsign → airline parsing,
a **reconciliation test** (movements in the warehouse = records returned by the API, per call),
source freshness, and a **warning-level coverage monitor** for airport-days where more than 60%
of flights have an unknown origin/destination.

## Setup

> Full instructions coming in a later phase.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # then add your OpenSky client id/secret
```
