"""Publish the dbt marts as a small Parquet snapshot that the dashboard reads.

Output (committed to git, so Streamlit Community Cloud can serve it):

    dashboard/data/<mart>.parquet   one file per aggregated mart (no raw / row-level data)
    dashboard/data/manifest.json    export time, date range covered, row counts

Why a separate snapshot instead of reading the warehouse directly?
  * DuckDB allows one writer process per file, and while Airflow's load/dbt tasks hold it,
    other processes can't open it at all. The dashboard reads plain Parquet files instead,
    so it can never block (or be blocked by) the pipeline.
  * Only runs after `dbt test` passes, so the dashboard only ever shows tested data.
  * Small (~150 KB): aggregates only. Parquet was chosen over a DuckDB file because the
    same data is ~13x smaller (154 KB vs 2 MB) – it is re-committed on every refresh, and
    git keeps every version.
  * Deterministic: rows are written in a fixed order, so re-exporting unchanged data
    produces byte-identical files (no git diff).

All files are first written to a temp folder, then moved into place one by one, with the
manifest moved LAST – the dashboard's cache key is the manifest's modification time, so it
only reloads once a complete new snapshot is in place.

Usage:  python -m dashboard.export_marts
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from extract import config

log = logging.getLogger(__name__)

SNAPSHOT_DIR = Path(
    os.environ.get("RUNWAYIQ_SNAPSHOT_DIR", config.PROJECT_ROOT / "dashboard" / "data")
)
MANIFEST = "manifest.json"

# Aggregated marts the dashboard reads. Fact tables (one row per flight) stay in the warehouse.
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


def portable_select(con: duckdb.DuckDBPyConnection, source_sql: str) -> str:
    """SELECT over `source_sql` with DuckDB-specific types cast to plain ones.

    sum() in DuckDB returns HUGEINT (128-bit), which Parquet stores as DECIMAL – pandas
    would then hand the dashboard slow Python Decimal objects. Cast to BIGINT / DOUBLE.
    """
    cols = con.execute(f"DESCRIBE {source_sql}").fetchall()
    exprs = []
    for name, dtype, *_ in cols:
        quoted = f'"{name}"'
        if dtype in ("HUGEINT", "UHUGEINT"):
            exprs.append(f"CAST({quoted} AS BIGINT) AS {quoted}")
        elif dtype.startswith("DECIMAL"):
            exprs.append(f"CAST({quoted} AS DOUBLE) AS {quoted}")
        else:
            exprs.append(quoted)
    return f"SELECT {', '.join(exprs)} FROM ({source_sql}) ORDER BY ALL"


def export(warehouse: Path, target_dir: Path) -> dict:
    """Write the snapshot into `target_dir`. Returns the manifest."""
    if not warehouse.exists():
        raise FileNotFoundError(f"Warehouse not found: {warehouse} (run the pipeline first)")
    target_dir.mkdir(parents=True, exist_ok=True)
    staging = target_dir.parent / f".{target_dir.name}.tmp"
    shutil.rmtree(staging, ignore_errors=True)
    staging.mkdir(parents=True)

    sources = {t: f"SELECT * FROM wh.marts.{t}" for t in MART_TABLES}
    sources["dim_airports"] = DIM_AIRPORTS_SQL

    try:
        counts: dict[str, int] = {}
        with duckdb.connect() as con:  # in-memory; the warehouse is attached read-only
            con.execute(f"ATTACH '{warehouse}' AS wh (READ_ONLY)")
            for name, sql in sources.items():
                path = staging / f"{name}.parquet"
                con.execute(
                    f"COPY ({portable_select(con, sql)}) TO '{path}' "
                    "(FORMAT parquet, COMPRESSION zstd)"
                )
                counts[name] = con.execute(
                    f"SELECT count(*) FROM read_parquet('{path}')"
                ).fetchall()[0][0]
            first_day, last_day = con.execute(
                "SELECT min(flight_date), max(flight_date) FROM wh.marts.mart_daily_airport_traffic"
            ).fetchall()[0]

        manifest = {
            "source": "OpenSky Network (https://opensky-network.org) and OurAirports",
            "exported_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "first_day": first_day.isoformat() if first_day else None,
            "last_day": last_day.isoformat() if last_day else None,
            "tables": counts,
        }
        (staging / MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n")

        # Move data files first and the manifest last (see module docstring).
        for name in sources:
            os.replace(staging / f"{name}.parquet", target_dir / f"{name}.parquet")
        os.replace(staging / MANIFEST, target_dir / MANIFEST)
        # Remove files from marts that are no longer exported.
        for stale in target_dir.glob("*.parquet"):
            if stale.stem not in sources:
                stale.unlink()
                log.info("Removed stale %s", stale.name)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return manifest


def snapshot_size(target_dir: Path) -> int:
    return sum(p.stat().st_size for p in target_dir.iterdir() if p.is_file())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--warehouse", type=Path, default=config.DUCKDB_PATH)
    parser.add_argument("--target", type=Path, default=SNAPSHOT_DIR)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        manifest = export(args.warehouse, args.target)
    except (FileNotFoundError, duckdb.Error) as exc:
        log.error("Export failed: %s", exc)
        return 1
    for table, n in manifest["tables"].items():
        log.info("%-28s %8d rows", table, n)
    log.info("Snapshot %s .. %s written to %s (%.0f KB)", manifest["first_day"],
             manifest["last_day"], args.target, snapshot_size(args.target) / 1024)
    return 0


if __name__ == "__main__":
    sys.exit(main())
