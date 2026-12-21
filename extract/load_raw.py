"""Load landed OpenSky JSON files into the `raw` schema of DuckDB.

Tables:
    raw.opensky_flights   one row per flight record returned by the API
    raw.opensky_requests  one row per API call (airport, direction, day) – including
                          calls that returned zero flights, so "no data" is distinguishable
                          from "not extracted yet"

Idempotent: for every file we DELETE the rows for its (flight_date, airport, direction)
and INSERT them again inside one transaction. Loading the same day twice therefore gives
exactly the same table.

Usage:
    python -m extract.load_raw --date 2026-12-20
    python -m extract.load_raw --start 2026-12-01 --end 2026-12-20
    python -m extract.load_raw --all
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd

from extract import config
from extract.extract_flights import date_range

log = logging.getLogger(__name__)

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.opensky_flights (
    flight_date                          DATE NOT NULL,
    queried_airport                      VARCHAR NOT NULL,
    direction                            VARCHAR NOT NULL,
    icao24                               VARCHAR,
    callsign                             VARCHAR,
    first_seen                           BIGINT,
    last_seen                            BIGINT,
    est_departure_airport                VARCHAR,
    est_arrival_airport                  VARCHAR,
    est_departure_airport_horiz_distance INTEGER,
    est_departure_airport_vert_distance  INTEGER,
    est_arrival_airport_horiz_distance   INTEGER,
    est_arrival_airport_vert_distance    INTEGER,
    departure_airport_candidates_count   INTEGER,
    arrival_airport_candidates_count     INTEGER,
    source_file                          VARCHAR NOT NULL,
    extracted_at                         TIMESTAMPTZ,
    loaded_at                            TIMESTAMPTZ DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS raw.opensky_requests (
    flight_date             DATE NOT NULL,
    queried_airport         VARCHAR NOT NULL,
    direction               VARCHAR NOT NULL,
    http_status             INTEGER,
    record_count            INTEGER,
    credits_remaining_after INTEGER,
    window_begin            BIGINT,
    window_end              BIGINT,
    source_file             VARCHAR NOT NULL,
    extracted_at            TIMESTAMPTZ,
    loaded_at               TIMESTAMPTZ DEFAULT current_timestamp,
    PRIMARY KEY (flight_date, queried_airport, direction)
);
"""

# API field name -> raw column name
FLIGHT_FIELDS: dict[str, str] = {
    "icao24": "icao24",
    "callsign": "callsign",
    "firstSeen": "first_seen",
    "lastSeen": "last_seen",
    "estDepartureAirport": "est_departure_airport",
    "estArrivalAirport": "est_arrival_airport",
    "estDepartureAirportHorizDistance": "est_departure_airport_horiz_distance",
    "estDepartureAirportVertDistance": "est_departure_airport_vert_distance",
    "estArrivalAirportHorizDistance": "est_arrival_airport_horiz_distance",
    "estArrivalAirportVertDistance": "est_arrival_airport_vert_distance",
    "departureAirportCandidatesCount": "departure_airport_candidates_count",
    "arrivalAirportCandidatesCount": "arrival_airport_candidates_count",
}
FLIGHT_COLUMNS = [
    "flight_date", "queried_airport", "direction", *FLIGHT_FIELDS.values(),
    "source_file", "extracted_at",
]


def connect(db_path: Path | None = None) -> duckdb.DuckDBPyConnection:
    path = db_path or config.DUCKDB_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute(DDL)
    return con


def load_file(con: duckdb.DuckDBPyConnection, path: Path) -> int:
    """Replace one (day, airport, direction) slice with the contents of `path`."""
    doc = json.loads(path.read_text())
    key = (doc["flight_date"], doc["airport"], doc["direction"])
    source = (
        str(path.relative_to(config.DATA_DIR)) if path.is_relative_to(config.DATA_DIR)
        else str(path)
    )

    rows = [
        {
            "flight_date": doc["flight_date"],
            "queried_airport": doc["airport"],
            "direction": doc["direction"],
            **{col: f.get(api) for api, col in FLIGHT_FIELDS.items()},
            "source_file": source,
            "extracted_at": doc["extracted_at"],
        }
        for f in doc["flights"]
    ]
    flights_df = pd.DataFrame(rows, columns=FLIGHT_COLUMNS)  # noqa: F841 – used by SQL below

    con.execute("BEGIN TRANSACTION")
    try:
        where = "flight_date = ? AND queried_airport = ? AND direction = ?"
        con.execute(f"DELETE FROM raw.opensky_flights WHERE {where}", key)
        con.execute(f"DELETE FROM raw.opensky_requests WHERE {where}", key)
        if rows:
            cols = ", ".join(FLIGHT_COLUMNS)
            con.execute(f"INSERT INTO raw.opensky_flights ({cols}) SELECT {cols} FROM flights_df")
        con.execute(
            """INSERT INTO raw.opensky_requests (flight_date, queried_airport, direction,
                   http_status, record_count, credits_remaining_after, window_begin,
                   window_end, source_file, extracted_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            [*key, doc["http_status"], doc["record_count"], doc["credits_remaining_after"],
             doc["window_begin"], doc["window_end"], source, doc["extracted_at"]],
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return len(rows)


def files_for_days(days: list[date], raw_dir: Path | None = None) -> list[Path]:
    base = raw_dir or config.RAW_DIR
    return sorted(p for d in days for p in (base / f"date={d.isoformat()}").glob("*.json"))


def load(files: list[Path], db_path: Path | None = None) -> int:
    if not files:
        log.warning("No raw files found to load.")
        return 0
    total = 0
    with connect(db_path) as con:
        for path in files:
            n = load_file(con, path)
            total += n
            log.info("Loaded %-35s %5d rows", f"{path.parent.name}/{path.name}", n)
        count = con.execute("SELECT count(*) FROM raw.opensky_flights").fetchone()[0]
    log.info("Loaded %d files / %d rows. raw.opensky_flights now has %d rows.",
             len(files), total, count)
    return total


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description="Load raw OpenSky JSON into DuckDB.")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--date", type=date.fromisoformat)
    g.add_argument("--start", type=date.fromisoformat)
    g.add_argument("--all", action="store_true", help="load every landed file")
    p.add_argument("--end", type=date.fromisoformat)
    args = p.parse_args(argv)

    if args.all:
        files = sorted(config.RAW_DIR.glob("date=*/*.json"))
    else:
        if args.start and not args.end:
            p.error("--start requires --end")
        days = [args.date] if args.date else date_range(args.start, args.end)
        files = files_for_days(days)
    try:
        load(files)
    except (duckdb.Error, json.JSONDecodeError, KeyError) as exc:
        log.error("Load failed: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
