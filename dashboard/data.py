"""Data access for the dashboard: short-lived, read-only reads of the snapshot file.

The dashboard never opens the warehouse that Airflow writes to – only the snapshot that
`dashboard.export_marts` publishes (see that module for why). Each query opens the file
read-only and closes it straight away, and results are cached in memory. The cache key
includes the file's modification time, so a fresh snapshot is picked up automatically.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

from dashboard.export_marts import DASHBOARD_DB_PATH


def snapshot_path() -> Path:
    # Read the env var on every call so tests (and a hosted deploy) can point elsewhere.
    return Path(os.environ.get("RUNWAYIQ_DASHBOARD_DB", DASHBOARD_DB_PATH))


def snapshot_version() -> float | None:
    """Modification time of the snapshot (None if it doesn't exist yet)."""
    path = snapshot_path()
    return path.stat().st_mtime if path.exists() else None


@st.cache_data(ttl=600, show_spinner=False)
def query(sql: str, version: float | None, params: tuple = ()) -> pd.DataFrame:
    """Run a read-only query against the snapshot. `version` is only part of the cache key."""
    for attempt in range(3):
        try:
            with duckdb.connect(str(snapshot_path()), read_only=True) as con:
                return con.execute(sql, list(params)).df()
        except duckdb.IOException:
            # Only possible in the instant the file is being swapped – wait and retry.
            if attempt == 2:
                raise
            time.sleep(0.5)
    raise RuntimeError("unreachable")


def table(name: str, version: float | None) -> pd.DataFrame:
    return query(f"SELECT * FROM {name}", version)
