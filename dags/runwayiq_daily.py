"""RunwayIQ daily ELT: extract -> load -> dbt run -> dbt test -> publish, one UTC day per run.

Two virtual environments
------------------------
Airflow 3.4's official constraints pin `pathspec==1.1.1`, while dbt-core 1.12 needs
`pathspec<1.1`, so they cannot share a venv. Airflow lives in `.venv-airflow`; this DAG
runs our extract code and dbt as *subprocesses* of the main `.venv` (absolute paths below).
Airflow only orchestrates; it never imports our project code or dbt.

Schedule
--------
Runs daily at 10:00 UTC for the *previous* UTC day. OpenSky builds flights in a nightly
batch; in our measurements a day was already complete 8 h after it ended, so 10:00 gives
margin. A completeness gate (each airport >= 50% of its recent median) catches a day that
was only partly published: the suspicious airport-day files are quarantined, the extract
task fails, and its retry (1 h later) re-downloads only those airport-days.

Credits & backfills
-------------------
* One DAG run = one day. Backfills run with --max-active-runs 1, and the `opensky_api`
  pool (1 slot) guarantees no two extracts call the API in parallel – even when a backfill
  overlaps a scheduled run. The `duckdb_writer` pool does the same for DuckDB writes.
* The extractor persists the last known credit balance; when it would go below the safety
  buffer it exits with code 2. The extract task turns that into AirflowFailException
  (fail WITHOUT retry), so later backfill runs stop immediately without spending credits.
  Re-run failed backfill days the next day (see README).
"""

from __future__ import annotations

import logging
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

log = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
MAIN_PYTHON = PROJECT_ROOT / ".venv" / "bin" / "python"
DBT = PROJECT_ROOT / ".venv" / "bin" / "dbt"
DBT_DIR = PROJECT_ROOT / "dbt_project"

# Extractor exit codes (see extract/extract_flights.py)
EXIT_PARTIAL_CREDITS = 2
EXIT_INCOMPLETE = 3
MIN_COMPLETENESS = 0.5

TARGET_DATE = "{{ ti.xcom_pull(task_ids='extract') }}"

# Pools (1 slot each, created by scripts/airflow_start.sh). max_active_runs does NOT stop a
# backfill run overlapping a scheduled run, so pools enforce the real constraints globally:
OPENSKY_POOL = "opensky_api"  # never two extracts spending credits at the same time
DUCKDB_POOL = "duckdb_writer"  # DuckDB allows a single writer process


def resolve_target_date(context: dict) -> str:
    """Explicit `target_date` param wins; otherwise the UTC day before the run's logical date."""
    override = context["params"].get("target_date")
    if override:
        return datetime.strptime(override, "%Y-%m-%d").date().isoformat()
    run_date = context.get("logical_date") or context["dag_run"].run_after
    return (run_date.astimezone(UTC).date() - timedelta(days=1)).isoformat()


@dag(
    dag_id="runwayiq_daily",
    description="OpenSky -> DuckDB -> dbt for Indian airports, one UTC day per run",
    schedule="0 10 * * *",  # 10:00 UTC daily
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,  # history is loaded with explicit, credit-aware backfills instead
    max_active_runs=1,  # one scheduled day at a time (backfills: see pools above)
    default_args={
        "owner": "runwayiq",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    params={
        "target_date": Param(
            None, type=["null", "string"], format="date",
            description="UTC day to process (YYYY-MM-DD). Empty = day before the logical date.",
        ),
        "force": Param(False, type="boolean", description="Re-download even if files exist."),
    },
    tags=["runwayiq", "elt"],
    doc_md=__doc__,
)
def runwayiq_daily() -> None:
    @task(retries=3, retry_delay=timedelta(hours=1), pool=OPENSKY_POOL)
    def extract() -> str:
        """Extract one UTC day from OpenSky (credit-aware). Returns the target date."""
        context = get_current_context()
        target = resolve_target_date(context)
        ti = context["ti"]
        cmd = [
            str(MAIN_PYTHON), "-m", "extract.extract_flights",
            "--date", target, "--min-completeness", str(MIN_COMPLETENESS),
        ]
        # Retries do NOT force a re-download: files that passed are kept (no wasted credits);
        # files that failed the completeness gate were quarantined, so only they are re-fetched.
        if context["params"].get("force"):
            cmd.append("--force")
        log.info("Target day %s (try %s): %s", target, ti.try_number, " ".join(cmd))

        proc = subprocess.run(
            cmd, cwd=PROJECT_ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        for line in proc.stdout.splitlines():
            log.info("%s", line)

        if proc.returncode == EXIT_PARTIAL_CREDITS:
            raise AirflowFailException(
                f"Stopped to protect OpenSky credits while extracting {target}. "
                "Not retrying – re-run this day after credits reset."
            )
        if proc.returncode == EXIT_INCOMPLETE:
            raise RuntimeError(f"{target} looks incompletely published; will retry")
        if proc.returncode != 0:
            raise RuntimeError(f"Extractor failed with exit code {proc.returncode}")
        return target

    load_raw = BashOperator(
        task_id="load_raw",
        pool=DUCKDB_POOL,
        bash_command=f"{MAIN_PYTHON} -m extract.load_raw --date {TARGET_DATE}",
        cwd=str(PROJECT_ROOT),
    )

    load_airports = BashOperator(
        task_id="load_airports",
        pool=DUCKDB_POOL,
        bash_command=f"{MAIN_PYTHON} -m extract.load_airports",  # uses cached CSV if present
        cwd=str(PROJECT_ROOT),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        pool=DUCKDB_POOL,
        bash_command=(
            f"([ -d dbt_packages ] || {DBT} deps) && {DBT} seed && {DBT} run"
        ),
        cwd=str(DBT_DIR),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        pool=DUCKDB_POOL,
        bash_command=f"{DBT} test",
        cwd=str(DBT_DIR),
        retries=0,  # a failing data test is a real problem, not a transient one
    )

    # Exports the marts as Parquet to dashboard/data/ (committed; see export_marts). Runs only
    # after dbt_test passes, so the dashboard never shows untested data. In the DuckDB pool
    # because even a read-only open of the warehouse conflicts with a writer.
    publish_dashboard = BashOperator(
        task_id="publish_dashboard",
        pool=DUCKDB_POOL,
        bash_command=f"{MAIN_PYTHON} -m dashboard.export_marts",
        cwd=str(PROJECT_ROOT),
    )

    # Sequential on purpose: every step after extract uses the single DuckDB file,
    # and DuckDB allows only one writer at a time.
    extract() >> load_raw >> load_airports >> dbt_run >> dbt_test >> publish_dashboard


runwayiq_daily()
