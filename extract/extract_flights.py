"""Extract daily arrivals/departures from OpenSky and land them as raw JSON files.

One file per (UTC day, airport, direction):

    data/raw/opensky/date=2026-12-20/VIDP_arrival.json

Idempotent: a day's file is written atomically and simply overwritten on re-run, so
running the same day twice never duplicates anything. Files that already exist are
skipped unless --force is given, which saves API credits on backfills and makes an
interrupted backfill resumable (just run it again tomorrow).

Usage:
    python -m extract.extract_flights --date 2026-12-20
    python -m extract.extract_flights --start 2026-12-01 --end 2026-12-20
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from extract import config
from extract.opensky_client import CreditBudgetExhausted, OpenSkyClient, OpenSkyError

log = logging.getLogger(__name__)

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_PARTIAL_CREDITS = 2  # stopped early to protect the daily credit limit


@dataclass(frozen=True)
class Task:
    day: date
    airport: str
    direction: str

    @property
    def path(self) -> Path:
        return raw_path(self.day, self.airport, self.direction)


def raw_path(day: date, airport: str, direction: str, raw_dir: Path | None = None) -> Path:
    base = raw_dir or config.RAW_DIR
    return base / f"date={day.isoformat()}" / f"{airport}_{direction}.json"


def day_window(day: date) -> tuple[int, int]:
    """Unix [begin, end) covering one full UTC day."""
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    return int(start.timestamp()), int((start + timedelta(days=1)).timestamp())


def date_range(start: date, end: date) -> list[date]:
    if end < start:
        raise ValueError(f"end ({end}) is before start ({start})")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def write_json_atomic(path: Path, payload: dict) -> None:
    """Write to a temp file then rename: a crash can never leave a half-written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as fh:
            json.dump(payload, fh)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def plan_tasks(days: list[date], airports: list[str], force: bool) -> list[Task]:
    tasks = [Task(d, a, kind) for d in days for a in airports for kind in config.DIRECTIONS]
    return tasks if force else [t for t in tasks if not t.path.exists()]


def run_task(client: OpenSkyClient, task: Task) -> int:
    begin, end = day_window(task.day)
    resp = client.get_flights(task.direction, task.airport, begin, end)
    payload = {
        "source": "opensky",
        "endpoint": f"/flights/{task.direction}",
        "airport": task.airport,
        "direction": task.direction,
        "flight_date": task.day.isoformat(),
        "window_begin": begin,
        "window_end": end,
        "extracted_at": datetime.now(UTC).isoformat(),
        "http_status": resp.http_status,
        "record_count": len(resp.flights),
        "credits_remaining_after": resp.credits_remaining,
        "flights": resp.flights,
    }
    write_json_atomic(task.path, payload)
    log.info(
        "%s %s %-9s -> %4d flights | credits left: %s",
        task.day, task.airport, task.direction, len(resp.flights), resp.credits_remaining,
    )
    return len(resp.flights)


def extract(days: list[date], airports: list[str], force: bool = False) -> int:
    """Extract all (day, airport, direction) combinations. Returns an exit code."""
    latest_allowed = datetime.now(UTC).date() - timedelta(days=1)
    if max(days) > latest_allowed:
        log.error("OpenSky publishes flights in a nightly batch; latest day allowed is %s",
                  latest_allowed)
        return EXIT_ERROR

    tasks = plan_tasks(days, airports, force)
    total = len(days) * len(airports) * len(config.DIRECTIONS)
    needed = len(tasks) * config.CREDITS_PER_CALL
    log.info(
        "Plan: %d day(s) x %d airport(s) x 2 = %d files; %d already present; "
        "%d calls needed ≈ %d credits (daily limit %d, safety buffer %d)",
        len(days), len(airports), total, total - len(tasks), len(tasks), needed,
        config.DAILY_CREDIT_LIMIT, config.CREDIT_SAFETY_BUFFER,
    )
    if not tasks:
        log.info("Nothing to do.")
        return EXIT_OK
    if needed > config.DAILY_CREDIT_LIMIT - config.CREDIT_SAFETY_BUFFER:
        log.warning("This needs more than one day's credits. It will stop at the safety "
                    "buffer; re-run tomorrow to resume (finished files are skipped).")

    if not (config.OPENSKY_CLIENT_ID and config.OPENSKY_CLIENT_SECRET):
        log.error("OPENSKY_CLIENT_ID / OPENSKY_CLIENT_SECRET missing – see .env.example")
        return EXIT_ERROR
    client = OpenSkyClient(config.OPENSKY_CLIENT_ID, config.OPENSKY_CLIENT_SECRET)

    done = 0
    try:
        for task in tasks:
            run_task(client, task)
            done += 1
            time.sleep(1)  # be polite to a free, community-run API
    except CreditBudgetExhausted as exc:
        log.warning("Stopped to protect credits after %d/%d calls: %s", done, len(tasks), exc)
        log.warning("Re-run the same command later to resume; completed files are skipped.")
        return EXIT_PARTIAL_CREDITS
    except OpenSkyError as exc:
        log.error("Extraction failed after %d/%d calls: %s", done, len(tasks), exc)
        return EXIT_ERROR

    log.info("Done: %d calls, credits remaining: %s", client.calls_made, client.credits_remaining)
    return EXIT_OK


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Extract OpenSky flights to raw JSON.")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--date", type=date.fromisoformat, help="single UTC day, YYYY-MM-DD")
    g.add_argument("--start", type=date.fromisoformat, help="first UTC day of a range")
    p.add_argument("--end", type=date.fromisoformat, help="last UTC day of a range (inclusive)")
    p.add_argument("--airports", nargs="+", default=list(config.AIRPORTS))
    p.add_argument("--force", action="store_true", help="re-download files that already exist")
    args = p.parse_args(argv)
    if args.start and not args.end:
        p.error("--start requires --end")
    return args


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args(argv)
    days = [args.date] if args.date else date_range(args.start, args.end)
    return extract(days, args.airports, force=args.force)


if __name__ == "__main__":
    sys.exit(main())
