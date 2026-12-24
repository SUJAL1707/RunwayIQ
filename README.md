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
- **Some airport-days are much lower than usual because receivers went offline.** Ahmedabad
  returned only ~50 flights/day on 9–12 Dec 2026 and ~100 on 23 Dec, against a usual ~270.
  Re-downloading gave identical numbers, so this is a gap in the source, not a pipeline bug.
  Those days are kept but flagged, and they distort Ahmedabad's weekly averages.
- Coverage is tracked inside the pipeline itself: `mart_data_coverage` reports, per airport
  per day, the share of flights with an unknown origin/destination **and** the day's volume
  compared with the airport's median of the 7 days on either side. The dashboard shows both
  and warns about flagged days.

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

## Orchestration (Airflow, local, no Docker)

DAG `runwayiq_daily` ([dags/runwayiq_daily.py](dags/runwayiq_daily.py)):
`extract → load_raw → load_airports → dbt_run → dbt_test → publish_dashboard`, one UTC day per run.

- **Two virtual environments.** Airflow 3.4.1's official constraints pin `pathspec==1.1.1`, but
  dbt-core 1.12 needs `pathspec<1.1`, so pip cannot install both in one venv. Airflow lives in
  `.venv-airflow`; the DAG runs the extractor and dbt from the main `.venv` as subprocesses.
- **Schedule:** daily at 10:00 UTC (15:30 IST) for the previous UTC day. OpenSky publishes
  flights in a nightly batch; in our measurements a day's data was already stable 8 hours after
  midnight UTC, so 10:00 leaves margin.
- **Completeness gate:** the extract fails if any airport has < 50% of its recent median
  count (the day may be only partly published). That airport-day's files are moved to
  `_incomplete/`, and the retry, 1 hour later, re-downloads only those – retries never
  re-download files that already passed. If the re-download is **identical** to the
  quarantined one, OpenSky has finished publishing and the low count is a real coverage gap:
  it is accepted (and flagged by `mart_data_coverage`) instead of retrying forever.
- **Retries:** extract 3× (1 h apart), other steps 2× (5 min); `dbt_test` never retries — a
  failing data test is a real problem.
- **Credit-aware backfills:** one day per DAG run, `max_active_runs=1`, and the extractor keeps
  the last known credit balance in `data/state/opensky_credits.json`. If credits are too low the
  extract task fails *without retrying* and later runs stop before making any API call.
- **Pools:** `opensky_api` (1 slot) for the extract and `duckdb_writer` (1 slot) for every task
  that writes to DuckDB. They serialise those tasks across *all* runs – `max_active_runs` alone
  does not stop a backfill run overlapping a scheduled run. `scripts/airflow_start.sh` creates them.

### Start / stop

```bash
scripts/install_airflow.sh        # one-time: creates .venv-airflow with the constraints file

# Option A – background (recommended)
scripts/airflow_start.sh          # UI at http://localhost:8080
scripts/airflow_stop.sh

# Option B – foreground in a terminal (Ctrl+C to stop)
source scripts/airflow_env.sh && airflow standalone
```

The login is `admin`; the generated password is in
`airflow_home/simple_auth_manager_passwords.json.generated`. New DAGs start **paused** – unpause
`runwayiq_daily` in the UI (or `airflow dags unpause runwayiq_daily`), otherwise neither the
schedule nor backfills will run.

### Backfill past days

```bash
source scripts/airflow_env.sh
# A backfill creates one run per 10:00 UTC tick between --from-date 00:00 and --to-date 00:00
# (so the to-date's own tick is excluded), and each run processes the day BEFORE its tick.
# This processes UTC days 2026-12-01 .. 2026-12-14:
airflow backfill create --dag-id runwayiq_daily \
    --from-date 2026-12-02 --to-date 2026-12-16 --max-active-runs 1
# Days that stopped on credits: re-run the next day
airflow backfill create --dag-id runwayiq_daily \
    --from-date 2026-12-02 --to-date 2026-12-16 --reprocess-behavior failed
```

One airport-day costs 30 credits, so a full day (7 airports) costs 420 credits, and ~8 days fit
in one day's 4,000-credit budget. Days already on disk cost nothing.
**Keep the Mac awake while Airflow runs.** `airflow_start.sh` wraps Airflow in `caffeinate -i`,
which prevents idle sleep but *not* lid-closed sleep. If the laptop sleeps mid-run, Airflow's
task tokens expire, tasks are marked failed, and the next attempt can collide with a still-alive
process holding the DuckDB lock. Re-run those days with `--reprocess-behavior failed`.

`airflow standalone` uses SQLite, which allows one writer: if a CLI command reports
`database is locked`, just run it again.

## Dashboard (Streamlit)

```bash
streamlit run dashboard/app.py          # http://localhost:8501
python -m dashboard.export_marts        # refresh the snapshot by hand (Airflow does this daily)
```

Filters for UTC days and airports, KPI tiles, and six tabs: **daily traffic**, **busiest
routes** (domestic, both ends known; one-way or combined directions), **busiest hours** (IST
heatmap + arrivals vs departures), **airline share** per airport, **weekly trends** (average
movements per day, week over week) and **data coverage** (unknown-share heatmap + flagged
airport-days). Every chart has a data table, and low-volume days trigger a warning banner.

- **Reads a snapshot, not the warehouse.** DuckDB allows one writer, and while Airflow writes
  to `runwayiq.duckdb` no other process can even open it read-only. So the DAG's last task,
  `publish_dashboard`, exports the aggregated marts (no raw or per-flight data) as Parquet to
  `dashboard/data/` plus a `manifest.json` with the date range and row counts – **~121 KB in
  total**. Files are staged in a temp folder and moved into place with the manifest last; the
  dashboard caches on the manifest's timestamp, so a new snapshot is picked up automatically.
- **Why Parquet, not a DuckDB file:** the same data is ~13x smaller (154 KB vs 2 MB), and the
  snapshot is committed to git on every refresh. Rows are written in a fixed order, so an
  unchanged re-export is byte-identical and creates no diff.
- **The snapshot is the only data in git.** `.gitignore` ignores every `*.duckdb` and all of
  `data/`, with an exception for `dashboard/data/*.parquet` and `manifest.json` only.
- **Only tested data is shown.** `publish_dashboard` runs only after `dbt_test` passes.
- **Attribution and date range** are shown at the top of the page (not only in the sidebar,
  which starts collapsed on phones). The coverage tab explains the Pune/Hyderabad gap.
- **Colours** follow the entity (Delhi is always blue, IndiGo is always blue in the airline
  view), were checked for colour-blind separation, and switch to their own dark-mode set.

### Deploy to Streamlit Community Cloud (free)

1. Commit and push the snapshot: `git add dashboard/data && git commit -m "Refresh dashboard snapshot"`.
2. On [share.streamlit.io](https://share.streamlit.io): **Create app** → repo `SUJAL1707/runwayiq`,
   branch `main`, main file `dashboard/app.py`, Python 3.12.
3. Cloud installs `dashboard/requirements.txt` (Streamlit, pandas, Plotly – not dbt/Airflow).
   No secrets are needed: the app only reads the committed snapshot.

The hosted app shows the data as of the last pushed snapshot. Locally, Airflow refreshes the
snapshot daily; push it to update the hosted app (Phase 6 can automate this with GitHub Actions).

## Setup

> Full instructions coming in a later phase.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # then add your OpenSky client id/secret
```
