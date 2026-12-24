"""Publish the dbt marts to a small, read-only snapshot file for the dashboard.

Why a separate file instead of reading the warehouse directly?
DuckDB allows one *writer* process per file, and while a process has the file open for
writing, other processes can't open it at all – not even read-only. If Streamlit kept the
warehouse open, Airflow's load/dbt tasks would fail with a lock error (and vice versa).

So the pipeline's last step copies the mart tables into `data/dashboard.duckdb`:
  * written to a temp file, then atomically renamed over the old snapshot – the dashboard
    sees either the old or the new version, never a half-written one;
  * only runs after `dbt test` passes, so the dashboard only ever shows tested data;
  * small (aggregates only), which also makes it easy to ship to a hosted dashboard later.

Usage:  python -m dashboard.export_marts
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

import duckdb

from extract import config

log = logging.getLogger(__name__)

DASHBOARD_DB_PATH = Path(
    os.environ.get("RUNWAYIQ_DASHBOARD_DB", config.DATA_DIR / "dashboard.duckdb")
)

# Aggregated marts the dashboard reads. The large fact tables stay in the warehouse.
MART_TABLES = (
    "mart_daily_airport_traffic",
    "mart_routes_daily",
    "mart_hourly_movements",
    "mart_airline_share_daily",
    "mart_weekly_trends",
    "mart_data_coverage",
)

# dim_airports has ~86k rows worldwide; keep only airports the dashboard can show.
DIM_AIRPORTS_SQL = """
    select * from wh.marts.dim_airports
    where is_tracked
       or airport_icao in (select origin_icao from wh.marts.mart_routes_daily)
       or airport_icao in (select destination_icao from wh.marts.mart_routes_daily)
"""


def export(warehouse: Path, target: Path) -> dict[str, int]:
    """Copy the marts from `warehouse` into a fresh snapshot at `target` (atomic swap)."""
    if not warehouse.exists():
        raise FileNotFoundError(f"Warehouse not found: {warehouse} (run the pipeline first)")
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{target.name}.tmp")
    tmp.unlink(missing_ok=True)

    counts: dict[str, int] = {}
    with duckdb.connect(str(tmp)) as con:
        con.execute(f"ATTACH '{warehouse}' AS wh (READ_ONLY)")
        for table in MART_TABLES:
            con.execute(f"CREATE TABLE {table} AS SELECT * FROM wh.marts.{table}")
        con.execute(f"CREATE TABLE dim_airports AS {DIM_AIRPORTS_SQL}")
        con.execute("""
            CREATE TABLE snapshot_info AS
            SELECT now()::timestamptz AS exported_at,
                   min(flight_date)   AS first_day,
                   max(flight_date)   AS last_day
            FROM mart_daily_airport_traffic
        """)
        for table in (*MART_TABLES, "dim_airports"):
            counts[table] = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        con.execute("DETACH wh")

    os.replace(tmp, target)  # atomic on the same filesystem
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--warehouse", type=Path, default=config.DUCKDB_PATH)
    parser.add_argument("--target", type=Path, default=DASHBOARD_DB_PATH)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        counts = export(args.warehouse, args.target)
    except (FileNotFoundError, duckdb.Error) as exc:
        log.error("Export failed: %s", exc)
        return 1
    for table, n in counts.items():
        log.info("%-28s %8d rows", table, n)
    log.info("Dashboard snapshot written to %s", args.target)
    return 0


if __name__ == "__main__":
    sys.exit(main())
