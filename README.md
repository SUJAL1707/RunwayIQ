# RunwayIQ

**A daily batch ELT pipeline that turns OpenSky's crowd-sourced flight data into traffic insights
for 7 major Indian airports. Built on free tools only: Python, DuckDB, dbt, Airflow and Streamlit.**

**▶ Live dashboard: [runwayiq.streamlit.app](https://runwayiq.streamlit.app/)**

![RunwayIQ dashboard: daily movements per airport (screenshot of 10–23 Dec 2026)](docs/images/dashboard-daily-traffic.png)

## Architecture

```mermaid
flowchart LR
    API["OpenSky Network API<br/>arrivals + departures"]
    OA["OurAirports CSV<br/>airport reference"]

    subgraph local["Airflow DAG · daily at 10:00 UTC · runs locally"]
        direction LR
        E["extract<br/>Python, credit-aware"] --> R["Raw JSON<br/>1 file per day · airport · direction"]
        R --> L["load_raw<br/>delete + insert per slice"]
        L --> W[("DuckDB<br/>warehouse")]
        W <--> T["dbt run + dbt test<br/>staging → intermediate → marts"]
        T --> X["publish_dashboard<br/>export marts only"]
    end

    API --> E
    OA --> W
    X --> P["Parquet snapshot<br/>aggregates only, committed to git"]
    P -->|git push| S["Streamlit Community Cloud<br/>runwayiq.streamlit.app"]
```

## At a glance

- **7 airports, daily data from 9 Dec 2026, refreshed periodically.** As of 25 Dec 2026: 17 days,
  ~67,000 airport movements. The dashboard header shows the exact range covered.
- **Idempotent end to end:** atomic raw files and delete-and-insert loads, so any day can be
  re-run without creating duplicates.
- **48 dbt data tests + 1 unit test.** These include a grain test on every mart and a
  reconciliation test that checks the warehouse movements match the API record counts.
- **Data quality is a feature, not a footnote.** A completeness gate stops the pipeline from
  loading half-published days. A coverage mart flags receiver outages, and the dashboard shows
  those flags.
- **Respects the API's limits:** 4,000 credits/day; backfills track the remaining balance and stop
  before running out.
- **Free and local:** no Docker, no paid cloud. The hosted dashboard reads a small Parquet
  export, never the warehouse.

## Screenshots

| Overview: KPIs, attribution and low-volume warning | Busiest hours (IST heatmap) |
|---|---|
| ![Dashboard overview with KPI tiles and data-quality warning](docs/images/dashboard-overview.png) | ![Average movements per hour heatmap](docs/images/dashboard-busiest-hours.png) |

---

## Contents

- [What it answers](#what-it-answers)
- [Stack](#stack)
- [Key design decisions](#key-design-decisions)
- [Setup](#setup)
- [Running the pipeline](#running-the-pipeline)
- [Data coverage & limitations](#data-coverage--limitations)
- [Project structure](#project-structure)
- [What I learned](#what-i-learned)

## What it answers

- Daily arrivals and departures per airport
- Busiest routes between Indian airports
- Busiest hours of the day (IST)
- Airline share (from the callsign prefix)
- Week-over-week trends
- How complete the data is, per airport per day

**Airports:** Delhi (VIDP), Mumbai (VABB), Bengaluru (VOBL), Chennai (VOMM), Kolkata (VECC),
Ahmedabad (VAAH), Kochi (VOCI).

## Stack

| Layer | Tool |
|---|---|
| Source | OpenSky Network REST API (OAuth2 client credentials) |
| Reference data | OurAirports airports CSV |
| Storage | DuckDB |
| Transform | dbt-core + dbt-duckdb, dbt_utils |
| Orchestration | Apache Airflow 3 (local, `airflow standalone`) |
| Dashboard | Streamlit + Plotly, hosted on Streamlit Community Cloud |
| Quality | pytest (unit tests and a headless dashboard test), dbt tests, ruff |

## Key design decisions

| Decision | Why |
|---|---|
| **Checked the data before building** | A 3-day coverage check showed that OpenSky barely covers Pune and Hyderabad, so they were swapped for Ahmedabad and Kochi before any pipeline code was written. |
| **ELT: keep raw JSON, transform in dbt** | The raw files are the source of truth, so every model can be rebuilt from them without spending API credits again. |
| **Idempotent loads** | The loader deletes and re-inserts each (day, airport, direction) slice in one transaction. Retries and backfills never create duplicates. |
| **Deduplicate in dbt, not in raw** | A Delhi→Mumbai flight appears in Delhi's departures *and* Mumbai's arrivals. Raw keeps both rows; staging builds one row per flight. |
| **Schedule chosen by measurement** | OpenSky publishes in a nightly batch. Its data was stable 8 h after midnight UTC, so the DAG runs at 10:00 UTC for the previous day. |
| **Completeness gate** | A day with less than 50% of an airport's usual volume is quarantined and retried. If an identical re-download comes back, the day is accepted and flagged as a real coverage gap. |
| **Two virtual environments** | Airflow's constraints file and dbt-core need different versions of `pathspec`. Airflow has its own venv and runs dbt and the extractor as subprocesses. |
| **Serving layer separate from the warehouse** | DuckDB has one writer and locks out all other processes. The dashboard therefore reads a Parquet export of the aggregated marts, and only after `dbt test` passes. |

## Setup

**You need:** macOS or Linux, Python 3.12, and a free [OpenSky](https://opensky-network.org)
account with an API client (Account → API Client).

```bash
git clone https://github.com/SUJAL1707/RunwayIQ.git && cd RunwayIQ

python3.12 -m venv .venv
.venv/bin/pip install -r requirements.txt

cp .env.example .env          # add OPENSKY_CLIENT_ID and OPENSKY_CLIENT_SECRET
.venv/bin/pytest -q           # check the install
```

`.env` is gitignored, and credentials are read only from there.

**Just want to see the dashboard?** You don't need credentials: the repo includes the
snapshot. Run `.venv/bin/streamlit run dashboard/app.py`.

## Running the pipeline

### 1. Extract & load

```bash
# One raw JSON file per (UTC day, airport, direction); files already on disk are skipped
.venv/bin/python -m extract.extract_flights --date 2026-12-20
.venv/bin/python -m extract.extract_flights --start 2026-12-01 --end 2026-12-20   # backfill

.venv/bin/python -m extract.load_raw --date 2026-12-20     # or --start/--end, or --all
.venv/bin/python -m extract.load_airports                   # OurAirports reference table
```

- **Credit budget:** each airport-day call costs 30 of the 4,000 daily credits, so a full day
  (7 airports × arrivals + departures) costs 420. The extractor prints the planned cost first
  and logs the remaining balance after every call. It stops (exit code 2) before going below
  a safety buffer. Re-running an interrupted backfill the next day resumes where it stopped.
- **End date clamp:** if a range runs into today, the extractor clamps it to yesterday (UTC),
  because today's data isn't published yet, and logs that it did so.

### 2. Transform (dbt)

```bash
cd dbt_project
../.venv/bin/dbt deps        # first time only (dbt_utils)
../.venv/bin/dbt build       # seed + models + tests, in dependency order
../.venv/bin/dbt docs generate && ../.venv/bin/dbt docs serve   # lineage graph
```

| Layer | Models | Materialization |
|---|---|---|
| Staging | `stg_opensky__flights`, `stg_opensky__requests`, `stg_ourairports__airports` | view |
| Intermediate | `int_flights__deduped` (one row per flight), `int_airport_movements` | view |
| Marts | `dim_airports`, `fct_flights`, `fct_airport_movements`, `mart_daily_airport_traffic`, `mart_routes_daily`, `mart_hourly_movements`, `mart_airline_share_daily`, `mart_weekly_trends`, `mart_data_coverage` | table |
| Seed | `airline_prefixes` (ICAO callsign prefix → airline name) | table |

The tests cover:
- the grain of every mart (no duplicate rows)
- accepted ranges for percentages and hours
- relationships to the airport dimension
- a **unit test** for parsing airline callsigns
- a **reconciliation test**: warehouse movements = records returned by the API, per call
- source freshness
- **warning-level monitors** for airport-days with poor coverage or unusually low volume

### 3. Orchestrate (Airflow, local, no Docker)

DAG `runwayiq_daily` ([dags/runwayiq_daily.py](dags/runwayiq_daily.py)) processes one UTC day
per run:
`extract → load_raw → load_airports → dbt_run → dbt_test → publish_dashboard`

```bash
scripts/install_airflow.sh    # one-time: .venv-airflow, using Airflow's constraints file
scripts/airflow_start.sh      # UI at http://localhost:8080 (user admin, password in
                              # airflow_home/simple_auth_manager_passwords.json.generated)
scripts/airflow_stop.sh
```

- **Retries:** extract retries 3 times, 1 hour apart; the other steps retry twice, 5 minutes
  apart. `dbt_test` never retries, because a failing data test is a real problem.
- **Credit-aware backfills:** one day per run and `max_active_runs=1`. When credits are low,
  the extract fails *without retrying*.
- **Pools:** `opensky_api` and `duckdb_writer`, 1 slot each. They keep API calls and DuckDB
  writes in sequence across *all* runs, so a backfill can't collide with the scheduled run.
- New DAGs start **paused**; unpause `runwayiq_daily` first.

```bash
# Backfill UTC days 2026-12-01 .. 2026-12-14. Each run processes the day BEFORE its 10:00 tick,
# and the --to-date tick is excluded.
source scripts/airflow_env.sh
airflow backfill create --dag-id runwayiq_daily \
    --from-date 2026-12-02 --to-date 2026-12-16 --max-active-runs 1
# Re-run days that failed (e.g. stopped on credits):  add --reprocess-behavior failed
```

**Running Airflow on a laptop:**
- **Sleep:** `airflow_start.sh` uses `caffeinate -i` to keep the Mac awake. This doesn't help
  when the lid is closed, and sleeping mid-run fails the running tasks.
- **`database is locked`:** Airflow's SQLite metadata DB allows one writer. If a CLI command
  reports this error, run it again.

### 4. Dashboard

```bash
.venv/bin/streamlit run dashboard/app.py         # http://localhost:8501
.venv/bin/python -m dashboard.export_marts       # refresh the snapshot by hand (Airflow does it daily)
```

The dashboard has KPI tiles, filters for days and airports, and six tabs: daily traffic,
busiest routes, busiest hours, airline share, weekly trends and data coverage.

- **Data tables:** every chart has one.
- **Colours** stay fixed per airport and airline, have been checked for colour-blind
  separation, and switch to a separate dark-mode set.
- **Attribution and date range** are at the top of the page, which keeps them visible on
  phones (the sidebar starts collapsed there).

**What gets published:** the `publish_dashboard` task exports only the aggregated marts:
- Parquet files plus a `manifest.json` in `dashboard/data/`: ~130 KB as of 25 Dec 2026. It grows
  with days × airports, not with the number of flights
- no raw or per-flight data

Parquet was chosen over a DuckDB file because, when measured on the first 15 days, the same data
took 154 KB instead of 2 MB. Rows
are written in a fixed order, so an unchanged re-export is byte-identical and creates no git
diff. This snapshot is the only data committed to git: `.gitignore` excludes `data/` and every
`*.duckdb` file.

**Deploying to Streamlit Community Cloud (free):**
1. Push the repo.
2. On [share.streamlit.io](https://share.streamlit.io), create an app from `SUJAL1707/RunwayIQ`,
   branch `main`, main file `dashboard/app.py`, Python 3.12.
3. Cloud installs only `dashboard/requirements.txt` and needs no secrets.

To update the live app, commit and push the refreshed `dashboard/data/`.

## Data coverage & limitations

OpenSky is crowd-sourced: volunteers run ADS-B receivers that pick up signals broadcast by
aircraft. A flight is only linked to an airport if a receiver hears the aircraft near that
airport, so coverage depends on where the receivers are. **All counts undercount real traffic,
so they are best read as trends.**

- **Pune and Hyderabad are not covered.** In a 3-day check, OpenSky returned ~5 flights/day
  for Pune and none for Hyderabad. They were replaced by Ahmedabad (~256/day) and Kochi
  (~191/day).
- **Mumbai is only partly covered.** It returned ~620 flights/day, very roughly 65% of its
  usual traffic based on approximate public figures.
- **Routes use only flights with both ends known**, which is about 70% of flights. The other
  end is usually missing because that airport has poor receiver coverage.
- **Coverage varies by airport.** In the first days of data, the share of flights with an unknown
  other end ranged from ~16% (Kochi) to ~40% (Delhi).
- **Receiver outages:** some airport-days are far below normal because receivers went offline.
  As of 25 Dec 2026, Ahmedabad had six: 9–12, 23 and 25 Dec, at roughly 20–45% of its usual
  volume. Re-downloading gave identical numbers, so the gap is in the source. These days are kept
  but flagged, and they pull Ahmedabad's weekly averages down. The dashboard's Data coverage
  tab always lists the current flagged days.
- **A few arrivals have no take-off time** because they were only heard on approach. They
  count as arrivals but don't appear in routes.
- **Time zones:** daily numbers use UTC days (the unit OpenSky is queried in), which run
  05:30–05:30 IST. Busiest-hour analysis is in IST.

`mart_data_coverage` measures this inside the pipeline, per airport per day:
- the share of flights with an unknown origin or destination
- the day's volume compared with that airport's median for the surrounding days

## Project structure

```
extract/       Extraction + loading (OpenSky -> raw JSON -> DuckDB), credit tracking
dbt_project/   dbt models (staging -> intermediate -> marts), tests, seed, macros
dags/          Airflow DAG
dashboard/     Streamlit app, mart export, committed Parquet snapshot (dashboard/data/)
scripts/       Airflow start/stop/install, Phase 0 data-coverage check
tests/         pytest: extractor, export, headless dashboard test
data/          Local raw JSON, DuckDB warehouse, credit state (gitignored)
```

## What I learned

- **Check the source before writing pipeline code.** Two of my first-choice airports had
  almost no data. Finding that in a 3-day check saved building marts on empty data.
- **Idempotency is what makes retries safe.** Atomic file writes and delete-and-insert loads
  meant every failure in this project was fixed by re-running the day.
- **Measure instead of guessing.** The schedule time came from watching when OpenSky's counts
  stopped changing. The snapshot format came from comparing file sizes (2 MB as DuckDB vs ~120 KB as sorted
  Parquet, on the first 15 days).
- **"Low" isn't always "late."** A low count can be data that isn't published yet or a real
  receiver outage. Comparing a re-download with the first download tells the two apart. Real
  gaps should be flagged and shown, not hidden or retried forever.
- **Dependency conflicts are an architecture decision.** Airflow and dbt couldn't share a venv,
  so Airflow became a scheduler that calls dbt as a subprocess. This also keeps the two
  loosely coupled.
- **Know your storage engine's concurrency model.** DuckDB's single-writer lock shaped the
  design: Airflow pools for the writing tasks, and a separate read-only snapshot for the dashboard.
- **Laptops aren't servers.** Sleep killed running tasks, which is why retries must never
  re-spend API credits on files that already passed.

---

Flight data: [OpenSky Network](https://opensky-network.org) · Airport data:
[OurAirports](https://ourairports.com/data/) (public domain)
