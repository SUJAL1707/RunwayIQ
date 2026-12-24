# CLAUDE.md – RunwayIQ

Portfolio batch ELT pipeline: OpenSky API → raw JSON → DuckDB → dbt → Parquet snapshot →
Streamlit. Owner is a fresher preparing for data engineering interviews: explain important
decisions in simple language, and keep INTERVIEW_NOTES.md current.

## Hard rules

- **Git:** never add "Co-Authored-By", "Generated with Claude Code" or any AI attribution to
  commits or PRs. Commits are authored only by the owner. **Never push** – the owner pushes.
  Small commits with clear messages.
- **Secrets:** OpenSky credentials live only in `.env` (gitignored). Never print, hardcode or
  commit them; check `git ls-files` before committing anything that could contain data.
- **Free only:** no paid APIs or cloud, **no Docker**.
- **Work in phases:** after each phase, stop, summarise, and wait for the owner's "go".
- **Other sessions:** more than one Claude session may work in this repo. Run `git status` and
  `git log -5` before editing, and re-read a file before changing it; don't overwrite
  uncommitted work you didn't write – ask.

## Environments (macOS M1, Homebrew Python 3.12 – NOT the default Anaconda `python3`)

| Venv | For | Create |
|---|---|---|
| `.venv` | extract/load, dbt, dashboard, tests | `/opt/homebrew/bin/python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt` |
| `.venv-airflow` | Airflow 3.4.1 only | `scripts/install_airflow.sh` (official constraints file) |

They are separate because Airflow's constraints pin `pathspec==1.1.1` and dbt-core 1.12 needs
`pathspec<1.1`. The DAG calls `.venv`'s Python and dbt by absolute path as subprocesses –
never import project code or dbt inside Airflow.

## Commands

```bash
.venv/bin/pytest -q                      # unit tests + headless dashboard smoke test
.venv/bin/ruff check .                   # lint (line length 100)
cd dbt_project && ../.venv/bin/dbt build # seed + models + tests
.venv/bin/python -m dashboard.export_marts   # refresh dashboard/data/ snapshot
.venv/bin/streamlit run dashboard/app.py     # dashboard at localhost:8501
scripts/airflow_start.sh / scripts/airflow_stop.sh   # Airflow UI at localhost:8080
```

## Things that cost or break something – check first

- **API credits:** 4,000/day, 30 per airport-day call, 420 per full day (7 airports). Extraction
  skips files already on disk; `--force` re-spends credits. Balance is cached in
  `data/state/opensky_credits.json`. Don't run extractions just to "try something".
- **DuckDB single writer:** while Airflow loads/runs dbt, nothing else can open
  `data/runwayiq.duckdb` (not even read-only). Check no DAG task is running before using it
  manually. Every DuckDB-writing DAG task is in the 1-slot `duckdb_writer` pool.
- **Laptop sleep** kills running Airflow tasks (expired task tokens). `airflow_start.sh` uses
  `caffeinate -i`, which can't stop lid-closed sleep.
- **SQLite metadata DB:** Airflow CLI commands can fail with `database is locked` – retry.

## Conventions

- **Idempotency everywhere:** raw files are written atomically per (UTC day, airport,
  direction); the loader deletes + inserts each slice in one transaction.
- **Time:** daily partitions are UTC days; hour-of-day analysis is IST (fixed +5:30).
- **Completeness gate:** a low airport-day is quarantined to `_incomplete/`; an identical
  re-download is accepted as a coverage gap and flagged in `mart_data_coverage`.
- **dbt layers:** staging (views) → intermediate (views) → marts (tables). Every mart has a
  grain test; keep the reconciliation test (warehouse movements = API record counts) passing.
- **Dashboard data:** the app reads ONLY `dashboard/data/*.parquet` + `manifest.json`, which
  is the only data committed to git (aggregates, ~121 KB). Never commit raw data or `*.duckdb`.
- **Charts:** colour follows the entity (fixed slot per airport/airline), palette validated
  for colour-blind separation with separate dark-mode values, a data table for every chart, and
  no dual axes.
- **Docs to update at the end of a phase:** README.md (user-facing), INTERVIEW_NOTES.md
  (interview prep), this file (only for lasting rules).
