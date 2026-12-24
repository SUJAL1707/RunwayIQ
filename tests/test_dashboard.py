"""Dashboard tests: the snapshot export, plus a smoke test that runs the whole app headless."""

from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from dashboard import export_marts

ROOT = Path(__file__).resolve().parent.parent


def make_warehouse(path: Path) -> None:
    """Tiny warehouse with the columns the export relies on."""
    with duckdb.connect(str(path)) as con:
        con.execute("CREATE SCHEMA marts")
        for table in export_marts.MART_TABLES:
            con.execute(f"CREATE TABLE marts.{table} AS SELECT DATE '2026-12-20' AS flight_date, "
                        "'VABB' AS origin_icao, 'VIDP' AS destination_icao")
        con.execute("""
            CREATE TABLE marts.dim_airports AS SELECT * FROM (VALUES
                ('VIDP', true), ('VABB', false), ('KJFK', false)) t(airport_icao, is_tracked)
        """)


def test_export_writes_parquet_and_trims_airports(tmp_path: Path) -> None:
    warehouse, target = tmp_path / "wh.duckdb", tmp_path / "out"
    make_warehouse(warehouse)
    manifest = export_marts.export(warehouse, target)
    assert manifest["tables"]["mart_daily_airport_traffic"] == 1
    # Tracked (VIDP) + airports that appear in routes (VABB); not the other ~86k (KJFK).
    assert manifest["tables"]["dim_airports"] == 2
    assert manifest["first_day"] == manifest["last_day"] == "2026-12-20"
    assert json.loads((target / "manifest.json").read_text()) == manifest
    assert sorted(p.stem for p in target.glob("*.parquet")) == sorted(
        [*export_marts.MART_TABLES, "dim_airports"])
    assert not (tmp_path / ".out.tmp").exists()  # staging folder cleaned up


def test_export_casts_hugeint_for_pandas(tmp_path: Path) -> None:
    """sum() gives HUGEINT in DuckDB; it must arrive in pandas as a plain integer."""
    warehouse, target = tmp_path / "wh.duckdb", tmp_path / "out"
    make_warehouse(warehouse)
    with duckdb.connect(str(warehouse)) as con:
        con.execute("CREATE OR REPLACE TABLE marts.mart_weekly_trends AS "
                    "SELECT DATE '2026-12-14' AS week_start, sum(x)::HUGEINT AS total, "
                    "round(avg(x), 1)::DECIMAL(9,1) AS avg_daily FROM range(5) t(x)")
    export_marts.export(warehouse, target)
    df = pd.read_parquet(target / "mart_weekly_trends.parquet")
    assert str(df["total"].dtype) == "int64"
    assert str(df["avg_daily"].dtype) == "float64"


def test_reexport_is_byte_identical_and_removes_stale_files(tmp_path: Path) -> None:
    warehouse, target = tmp_path / "wh.duckdb", tmp_path / "out"
    make_warehouse(warehouse)
    export_marts.export(warehouse, target)
    before = (target / "mart_routes_daily.parquet").read_bytes()
    (target / "old_mart.parquet").write_bytes(b"stale")
    export_marts.export(warehouse, target)
    assert (target / "mart_routes_daily.parquet").read_bytes() == before  # no git churn
    assert not (target / "old_mart.parquet").exists()


def test_export_fails_cleanly_without_warehouse(tmp_path: Path) -> None:
    assert export_marts.main(["--warehouse", str(tmp_path / "missing.duckdb"),
                              "--target", str(tmp_path / "out")]) == 1


SNAPSHOT = Path(os.environ.get("RUNWAYIQ_SNAPSHOT_DIR", ROOT / "dashboard" / "data"))


@pytest.mark.skipif(not (SNAPSHOT / "manifest.json").exists(),
                    reason="no dashboard snapshot (run the pipeline)")
def test_app_renders_without_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    from streamlit.testing.v1 import AppTest

    monkeypatch.setenv("RUNWAYIQ_SNAPSHOT_DIR", str(SNAPSHOT))
    at = AppTest.from_file(str(ROOT / "dashboard" / "app.py"), default_timeout=60).run()
    assert not at.exception, at.exception
    assert len(at.tabs) == 6
    assert at.metric[0].label == "Movements"
    captions = " ".join(c.value for c in at.caption)
    assert "OpenSky Network" in captions  # attribution visible in the main area
    assert "covers" in captions  # full date range shown
    assert any("Pune" in i.value and "Hyderabad" in i.value for i in at.info)
