"""Download the OurAirports airports CSV and load it as raw.ourairports_airports.

Why not a dbt seed? dbt seeds are meant for small, hand-maintained CSVs committed to git.
This file is ~80k rows / ~12 MB and maintained upstream, so we download it and load it
with DuckDB's fast CSV reader instead; dbt then reads it as a *source*.

Idempotent: CREATE OR REPLACE TABLE rebuilds the table on every run.

Usage:
    python -m extract.load_airports            # use cached CSV if present
    python -m extract.load_airports --refresh  # re-download first
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import tempfile
from pathlib import Path

import duckdb
import requests

from extract import config
from extract.load_raw import connect

log = logging.getLogger(__name__)

CSV_PATH = config.REFERENCE_DIR / "ourairports_airports.csv"


def download(url: str = config.OURAIRPORTS_URL, dest: Path = CSV_PATH) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    log.info("Downloading %s", url)
    resp = requests.get(url, timeout=120)
    resp.raise_for_status()
    fd, tmp = tempfile.mkstemp(dir=dest.parent, suffix=".tmp")
    with os.fdopen(fd, "wb") as fh:
        fh.write(resp.content)
    os.replace(tmp, dest)
    log.info("Saved %s (%.1f MB)", dest, dest.stat().st_size / 1e6)
    return dest


def load(csv_path: Path = CSV_PATH, db_path: Path | None = None) -> int:
    with connect(db_path) as con:
        con.execute(
            """CREATE OR REPLACE TABLE raw.ourairports_airports AS
               SELECT *, current_timestamp AS loaded_at
               FROM read_csv(?, header = true, sample_size = -1)""",
            [str(csv_path)],
        )
        n = con.execute("SELECT count(*) FROM raw.ourairports_airports").fetchone()[0]
    log.info("raw.ourairports_airports loaded: %d rows", n)
    return n


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--refresh", action="store_true", help="re-download the CSV")
    args = p.parse_args(argv)
    try:
        if args.refresh or not CSV_PATH.exists():
            download()
        load()
    except (requests.RequestException, duckdb.Error) as exc:
        log.error("Airport reference load failed: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
