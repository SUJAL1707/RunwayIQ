"""Data access for the dashboard: reads the Parquet snapshot written by export_marts.

The dashboard never opens the warehouse that Airflow writes to – only the snapshot in
dashboard/data/ (see `dashboard.export_marts` for why). Results are cached in memory; the
cache key includes the manifest's modification time, and the manifest is written last, so a
fresh snapshot is picked up automatically once it is complete.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import streamlit as st

from dashboard.export_marts import MANIFEST, SNAPSHOT_DIR


def snapshot_dir() -> Path:
    # Read the env var on every call so tests can point elsewhere.
    return Path(os.environ.get("RUNWAYIQ_SNAPSHOT_DIR", SNAPSHOT_DIR))


def snapshot_version() -> float | None:
    """Modification time of the manifest (None if no snapshot exists yet)."""
    path = snapshot_dir() / MANIFEST
    return path.stat().st_mtime if path.exists() else None


@st.cache_data(show_spinner=False)
def snapshot_info(version: float | None) -> dict:
    """Export time, date range and row counts. `version` is only part of the cache key."""
    return json.loads((snapshot_dir() / MANIFEST).read_text())


@st.cache_data(show_spinner=False)
def table(name: str, version: float | None) -> pd.DataFrame:
    return pd.read_parquet(snapshot_dir() / f"{name}.parquet")
