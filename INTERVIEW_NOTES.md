# RunwayIQ – Interview Notes

Personal prep notes: what I built, why, and how to explain it. Updated at the end of each phase.

---

## 30-second pitch

> "RunwayIQ is a batch ELT pipeline that tracks flight traffic at seven major Indian airports.
> It pulls daily arrivals and departures from the OpenSky Network API, lands the raw JSON,
> loads it into DuckDB, and models it with dbt into marts for daily traffic, busiest routes,
> busiest hours, airline share, week-over-week trends and data coverage. Airflow orchestrates it
> daily with retries, a completeness check and credit-aware backfills, and the results are on a
> public Streamlit dashboard. Everything is free: the pipeline runs on my laptop and the
> dashboard on Streamlit Community Cloud."

---

## Phase 0 – Validating the source before building

**What I did:** wrote a small script that called the OpenSky arrivals/departures endpoints for
candidate airports over 3 days and reported counts and data quality.

**Why:** a pipeline is only as good as its source. I checked coverage *before* writing any
pipeline code.

**What I found:**
- Delhi, Bengaluru, Chennai and Kolkata had good coverage; Mumbai was partial (~65% by rough
  public estimates).
- Pune (~5 flights/day) and Hyderabad (0) were effectively missing → dropped. A follow-up check
  added Ahmedabad and Kochi instead (both well covered).
- ~70% of flights had both origin and destination known.

**How to explain the gap:** OpenSky is crowd-sourced. Volunteers run ADS-B receivers that hear
signals broadcast by aircraft. An airport is only assigned if a receiver hears the plane near
that airport, so airports without nearby receivers show up as "unknown" at the other end.

**Likely question:** *"What would you do if the data was too sparse?"* → Switch source (e.g.
adsb.lol open data) or reconstruct flights from live position snapshots (`/states/all`), and
document limitations either way.

---

## Phase 1 – Project setup

- Python 3.12 virtual environment (not the system/Anaconda Python), `requirements.txt` with
  version **ranges** – see the Airflow clash in Phase 4 for why exact pins can hurt.
- Secrets in `.env` (gitignored), `.env.example` committed so others know what to set.
- `ruff` for linting, `pytest` for tests, small commits.

---

## Phase 2 – Extract & load

**Design:** one raw JSON file per (UTC day, airport, direction), e.g.
`data/raw/opensky/date=2026-12-20/VIDP_arrival.json`, then loaded into `raw.*` tables in DuckDB.

**Key concepts:**
- **ELT vs ETL:** load raw data first, transform inside the warehouse (dbt). The raw layer
  keeps the source exactly as received, so transformations can be fixed and re-run without
  re-calling the API.
- **Idempotency:** running the same day twice gives the same result.
  - Files are written to a temp file and then renamed (atomic) – a crash never leaves half a file.
  - The loader does *delete this day's slice + insert* inside one transaction.
  - Why it matters: OpenSky slightly revises past days (699 → 698 flights), so appending would
    double-count or keep stale data.
- **OAuth2 client credentials:** exchange client id + secret for a short-lived bearer token;
  cache it and refresh before expiry.
- **API budget:** 4,000 credits/day, 30 credits per airport-day call. The extractor logs the
  planned cost, logs remaining credits after each call, and stops before a safety buffer.
- **Logging empty calls:** `raw.opensky_requests` records every call, even ones with zero
  flights – so "zero flights" is distinguishable from "never extracted".
- **Raw has duplicates on purpose:** a Delhi→Mumbai flight appears in Delhi's departures *and*
  Mumbai's arrivals (12,191 rows vs 10,031 unique flights in the first load). Dedup is a
  transformation concern → dbt.
- **Seed vs source:** the OurAirports CSV (86k rows, maintained upstream) is loaded as a raw
  table and read by dbt as a *source*; dbt *seeds* are for small, hand-curated CSVs.

---

## Phase 3 – dbt models & tests

**Layers:**
- *Staging* (views): clean/rename/type, one model per source table. Airline prefix parsed from
  the callsign (`IGO123` → `IGO`; `VTABC` is an aircraft registration, not an airline).
- *Intermediate* (views): `int_flights__deduped` (one row per physical flight) and
  `int_airport_movements` (one row per arrival/departure at a tracked airport).
- *Marts* (tables): `dim_airports`, `fct_flights`, `fct_airport_movements` + aggregate marts.

**Grain** = what one row represents. Every mart has a grain test
(`unique_combination_of_columns`). If I can state a model's grain, I can test it.

**Tests worth talking about:**
- **Reconciliation test:** per API call, movements in the fact table = records the API
  returned. Catches lost or duplicated rows anywhere between extract and marts.
- **dbt unit test** for the callsign → airline parsing logic (fixed input → expected output).
- **Coverage monitor** at *warn* severity: airport-days where >60% of flights have an unknown
  other end. It's a source property, not a bug, so warn instead of fail.
- Source tests: on the first run, `not_null(first_seen)` failed – 82 arrivals had no take-off
  time (only heard on approach). Decision: keep them (they're real arrivals), make that test a
  warning, and build the flight key from the landing time when take-off time is missing.

**Design choices:**
- Week-over-week compares **average daily** movements, so partial weeks are comparable; only
  compares with the immediately preceding week.
- Daily numbers use **UTC days** (the API's unit); busiest hours use **IST** (what users think in).
  IST is a fixed +5:30, so a simple interval is enough.
- "Tracked airports" are derived from the API calls made, so the list lives in one place.

**Early results:** Mumbai→Delhi busiest domestic route, IndiGo ~47% of movements, Delhi peaks
around 11:00–13:00 and 17:00–18:00 IST; unknown-other-end ranges from ~16% (Kochi) to ~40% (Delhi).

---

## Phase 4 – Airflow orchestration

**DAG:** `extract → load_raw → load_airports → dbt_run → dbt_test`, one UTC day per run.

**Two virtual environments (dependency isolation):**
- Airflow's official constraints file pins exact versions of everything it depends on.
  Airflow 3.4.1 pins `pathspec==1.1.1`; dbt-core 1.12 needs `pathspec<1.1` → pip can't satisfy
  both (I proved it with `pip install --dry-run`).
- Solution: Airflow in `.venv-airflow`, project + dbt in `.venv`; the DAG calls the project's
  Python/dbt by absolute path as subprocesses.
- **Trade-off:** + no dependency conflicts, each side upgrades independently, Airflow is only an
  orchestrator (same pattern as running tasks in containers). − two environments to install,
  no in-process Python calls between Airflow and project code, results passed via exit codes,
  files and XCom instead of Python objects.

**Scheduling:**
- Runs at 10:00 UTC for the previous UTC day. OpenSky's docs only say "nightly batch", so I
  measured: a day fetched 8.3 h after it ended was within 0.5% of later fetches; days re-fetched
  after 2–5 days were identical. 10:00 gives margin beyond the earliest verified point.
- **Completeness gate** as a safety net: fail if an airport has < 50% of its recent median.
  The suspicious airport-day files are *quarantined* (moved to `_incomplete/`), so the retry 1 h
  later re-downloads only those – 60 credits instead of 420.
- Airflow 3 detail: cron schedules run *at* the logical date (no data interval by default), so
  target day = logical date − 1 day.

**Retries & failure semantics:**
- Exit codes as a contract between the extractor and Airflow: 1 = error (retry),
  2 = credits low (`AirflowFailException` – fail **without** retry, retrying can't help),
  3 = incomplete data (retry; only the quarantined files are re-downloaded).
- `dbt_test` has 0 retries: a failed data test is a real problem, not a transient one.

**Credit-aware backfill:**
- One day per run; backfill with `--max-active-runs 1`.
- The last known credit balance is persisted to a JSON file, so a new process knows the balance
  without spending a call; a 429 response's Retry-After is stored too.
- When credits run low, the current run fails fast and later backfill runs stop before any call.
  Next day: `airflow backfill create ... --reprocess-behavior failed`.
- Days already on disk cost 0 credits (files are skipped), which makes backfills resumable.

**A real bug I hit and fixed (good story):** the first backfill run overlapped with a scheduled
run – `max_active_runs` didn't prevent it in Airflow 3 – and `load_raw` failed with a DuckDB
lock error because dbt in the other run held DuckDB's single writer lock. Fix: **Airflow pools**
with 1 slot – `duckdb_writer` for every task that writes to DuckDB and `opensky_api` for the
extract – which serialise those tasks across *all* runs, scheduled or backfill.

**Second real incident – the laptop went to sleep mid-backfill (good "debugging" story):**
- Symptom: 15-second tasks took 30+ minutes and failed; logs showed `Signature has expired` /
  `Invalid auth token`, DuckDB lock errors and network errors.
- Investigation: task timestamps had gaps → `pmset -g log` showed the Mac entered clamshell sleep
  3 minutes after the backfill started and only woke for ~2 seconds every ~15 minutes.
- Root cause: Airflow 3 task processes talk to the API server with short-lived signed (JWT)
  tokens; they expired across sleeps, Airflow marked tasks as failed and started retries while
  the original dbt process was still alive and holding DuckDB's lock.
- It also exposed a design flaw: retries re-downloaded with `--force` on *any* failure, which
  wastes credits and needed the network. Fixed with the quarantine approach above, wrapped the
  token request's network errors into a clean `OpenSkyError`, and run Airflow under
  `caffeinate -i`.
- Lesson: a laptop isn't a server. That's the argument for a scheduled cloud runner (e.g.
  GitHub Actions) for the "always-on" version.

**Third real incident – a completeness gate that could never pass (good "design flaw" story):**
- Symptom: the 24 Dec run (target 23 Dec) kept failing the completeness gate for Ahmedabad:
  100 flights vs a usual ~280.
- Investigation: the retry an hour later returned *exactly* the same 43 + 57 flights. Data
  that is still being published grows; identical data means publishing has finished. Mumbai
  was also ~30% low that day → most likely receivers in western India were offline.
- Flaw: my gate assumed "low = not published yet", so one under-covered airport would block
  the whole day (all 7 airports) forever.
- Fix: if the re-download is identical to the quarantined copy, accept it as a coverage gap,
  log a warning, and let `mart_data_coverage` flag it (new `is_low_volume` column). Two tests
  cover "identical → accept" and "changed → keep retrying". The 4th attempt then passed.
- Follow-up: the mart compares each day with the median of the 7 days *on both sides*. That
  also flagged Ahmedabad 9–12 Dec (~50/day), which the backwards-only check couldn't see
  because they were the first days of history. Lesson: a live gate can only look back; a
  retrospective quality model can look both ways.

**Other gotchas:**
- New DAGs start **paused**; backfill runs stay queued until unpaused.
- `airflow standalone` uses SQLite (single writer) → occasional `database is locked` from the CLI;
  retry. In production you'd use Postgres and the LocalExecutor/CeleryExecutor.
- `--to-date` in `airflow backfill create`: runs are created for schedule ticks between the two
  dates at midnight, so the to-date's own 10:00 tick isn't included.

**Likely questions:**
- *"Why not Docker?"* – constraint of the project (laptop, free); the two-venv setup gives the
  same isolation benefit for this case.
- *"How would you productionise this?"* – Postgres metadata DB, a proper executor, secrets in a
  secrets backend instead of `.env`, alerting on failures (email/Slack callbacks), object storage
  (S3/ADLS) for raw files, and a warehouse that supports concurrent writers.
- *"What happens if OpenSky is down?"* – the extract task retries (3× with 1 h delay); if all
  fail, the run fails, nothing downstream runs, and the day can be re-run later idempotently.

---

## Phase 5 – Streamlit dashboard

**What it shows:** KPI tiles + tabs for daily traffic, busiest routes, busiest hours (IST),
airline share, weekly trends and data coverage, with filters for days and airports. A banner
warns when the selected range contains low-volume (receiver-gap) days.

**The key design decision – serving layer separate from the warehouse:**
- DuckDB is single-writer, and while a process writes, *no other process can open the file*,
  not even read-only. A dashboard holding the warehouse open would break Airflow's loads.
- So the DAG's last task (`publish_dashboard`) exports the aggregated marts as **Parquet**
  files to `dashboard/data/` plus a `manifest.json` (date range, row counts, export time).
  It's the same idea as "publishing" a dataset to a serving layer.
- Files are staged in a temp folder, moved into place, **manifest last**. The dashboard caches
  on the manifest's timestamp, so it only reloads once a complete snapshot is in place.
- It runs only after `dbt_test` passes, so the dashboard never shows untested data.
- **The snapshot is committed to git** (~121 KB) so the free hosted app has data, and it's the
  *only* data in git: `.gitignore` ignores all `*.duckdb` and `data/`, with an exception for
  `dashboard/data/*.parquet` + `manifest.json`. No raw or per-flight data is published.

**Why Parquet over a DuckDB file for the snapshot (a measured decision):**
- First version was a DuckDB file: 2 MB. The same tables as zstd Parquet: 154 KB, ~121 KB
  once rows are sorted. ~13-17x smaller matters because git keeps *every* committed version.
- Parquet files are plain files – no lock at all, unlike opening a DuckDB database.
- Sorted rows (`ORDER BY ALL`) make the export **deterministic**: unchanged data → identical
  bytes → no git diff, so the history only grows when the data really changes.
- Type gotcha: DuckDB's `sum()` returns HUGEINT (128-bit), which Parquet stores as DECIMAL and
  pandas reads as slow Python `Decimal` objects – the export casts to BIGINT/DOUBLE (tested).

**Chart choices (be ready to justify):**
- Lines for change over time, horizontal bars for rankings (long route labels read well),
  heatmaps for hour × airport, 100% stacked bars for share.
- Colour follows the entity, not its rank: Delhi is always the same colour whatever is
  filtered. Palette checked for colour-blind separation; dark mode has its own values.
- Every chart has a data table (accessibility and exact numbers).
- Honest framing: captions say counts undercount real traffic, routes use only flights with
  both ends known, and weeks with receiver gaps are called out.

**Testing a UI:** Streamlit's `AppTest` runs the whole app headless in pytest and fails on any
exception; it also asserts the OpenSky attribution, the date range and the Pune/Hyderabad note
are on the page. The export has its own unit tests (Parquet + manifest, airport table trimmed
from 86k rows to the ~420 used, HUGEINT casting, byte-identical re-export, stale-file cleanup).

**Mobile:** the sidebar starts collapsed on phones, so attribution and the covered date range
are also shown at the top of the main page, not only in the sidebar.

**Deploying for free:** Streamlit Community Cloud runs `dashboard/app.py` from the GitHub repo
and installs only `dashboard/requirements.txt` (Streamlit, pandas, Plotly) – the hosted app
needs no secrets, dbt or Airflow because it only reads the committed snapshot.

**The completeness gate meeting a real gap (Phase 4 → 5 story):** on 23 Dec Ahmedabad
returned 100 records vs a median of 281 – traffic normal until ~07:00 UTC, then almost
nothing (receivers offline). The gate quarantined it; the retry an hour later re-downloaded
just that airport (60 credits), got *identical* counts, and accepted it as a coverage gap
because identical downloads mean OpenSky had finished publishing. The coverage mart now also
flags days far below the airport's usual volume, and the dashboard warns about them.

**Gotcha:** setting a custom colour in `.streamlit/config.toml` creates a fixed light theme and
turns off automatic dark mode – the page stayed light while the charts switched to dark colours.

**Likely questions:**
- *"Why not query the warehouse directly?"* – single-writer lock; separating serving from
  processing is also what you'd do in production (e.g. a BI extract or a read replica).
- *"How would it scale?"* – the snapshot only holds aggregates, so its size grows with
  days × airports, not with flights. For many users: host it (Streamlit Community Cloud) or
  move the marts to a warehouse that supports concurrent readers and writers.

---

## Phase 6 – README & presenting the project

**Live demo:** https://runwayiq.streamlit.app/ (open it at the start of an interview, or
share it before one).

**How the README is ordered (recruiters skim for ~30 seconds):** a one-line summary, the live
link, a screenshot and the architecture diagram come first. Then a short "at a glance" list
with real numbers, then the screenshots. Setup, commands and limitations come further down for
engineers who want the detail. The architecture diagram is Mermaid, so GitHub renders it from
text: there is no image to keep up to date, and it shows in diffs.

**Resume bullet points (pick 2–3):**
- Built a daily batch ELT pipeline (Python, DuckDB, dbt, Airflow) that ingests OpenSky flight
  data for 7 Indian airports. Idempotent loads and credit-aware backfills keep it within a
  4,000-credit/day API limit.
- Modelled ~60,000 airport movements into 9 dbt marts (staging → intermediate → marts) with
  48 data tests, a unit test and a reconciliation test that matches warehouse movements to
  API record counts.
- Designed data-quality controls: a completeness gate that quarantines partly published days
  and tells late data apart from real receiver outages, plus a coverage mart shown on the
  dashboard.
- Shipped a public Streamlit dashboard (runwayiq.streamlit.app) that reads a 121 KB Parquet
  export of the marts, which separates serving from DuckDB's single-writer warehouse. The
  hosting cost is zero.

**"Walk me through your project" in 2 minutes:** problem (Indian airport traffic from free
crowd-sourced data) → the Phase 0 check that dropped Pune and Hyderabad → architecture
(diagram) → one hard problem: low counts that could mean late data *or* a receiver outage,
solved by comparing a re-download with the first download → the result (the live dashboard,
plus tests that run on every build).

**What I'd do next (good answer to "how would you improve it?"):**
- Run the schedule somewhere that's always on (a free GitHub Actions cron or a small VM) so
  the laptop doesn't need to be awake, and push the snapshot automatically.
- Add alerting (email or Slack) when the completeness gate or a dbt warning fires.
- Move the marts to a warehouse that allows concurrent readers if many users need live data.
- Use incremental dbt models once the history grows (today, full rebuilds take seconds).
