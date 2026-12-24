"""Dashboard tests: the snapshot export, plus a smoke test that runs the whole app headless."""

from __future__ import annotations

import os
from pathlib import Path

import duckdb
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


def test_export_copies_marts_and_trims_airports(tmp_path: Path) -> None:
    warehouse, target = tmp_path / "wh.duckdb", tmp_path / "out" / "dashboard.duckdb"
    make_warehouse(warehouse)
    counts = export_marts.export(warehouse, target)
    assert counts["mart_daily_airport_traffic"] == 1
    # Tracked (VIDP) + airports that appear in routes (VABB); not the other ~86k (KJFK).
    assert counts["dim_airports"] == 2
    with duckdb.connect(str(target), read_only=True) as con:
        assert con.execute("SELECT last_day FROM snapshot_info").fetchone()[0].isoformat() \
            == "2026-12-20"
    assert not list(target.parent.glob(".*.tmp"))  # temp file was swapped into place


def test_export_replaces_existing_snapshot(tmp_path: Path) -> None:
    warehouse, target = tmp_path / "wh.duckdb", tmp_path / "dashboard.duckdb"
    make_warehouse(warehouse)
    export_marts.export(warehouse, target)
    export_marts.export(warehouse, target)  # second run overwrites cleanly
    assert target.exists()


def test_export_fails_cleanly_without_warehouse(tmp_path: Path) -> None:
    assert export_marts.main(["--warehouse", str(tmp_path / "missing.duckdb"),
                              "--target", str(tmp_path / "d.duckdb")]) == 1


SNAPSHOT = Path(os.environ.get("RUNWAYIQ_DASHBOARD_DB", ROOT / "data" / "dashboard.duckdb"))


@pytest.mark.skipif(not SNAPSHOT.exists(), reason="no dashboard snapshot (run the pipeline)")
def test_app_renders_without_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    from streamlit.testing.v1 import AppTest

    monkeypatch.setenv("RUNWAYIQ_DASHBOARD_DB", str(SNAPSHOT))
    at = AppTest.from_file(str(ROOT / "dashboard" / "app.py"), default_timeout=60).run()
    assert not at.exception, at.exception
    assert len(at.tabs) == 6
    assert at.metric[0].label == "Movements"
