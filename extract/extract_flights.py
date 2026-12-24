"""Extract daily arrivals/departures from OpenSky and land them as raw JSON files.

One file per (UTC day, airport, direction):

    data/raw/opensky/date=2026-12-20/VIDP_arrival.json

Idempotent: a day's file is written atomically and simply overwritten on re-run, so
running the same day twice never duplicates anything. Files that already exist are
skipped unless --force is given, which saves API credits on backfills and makes an
interrupted backfill resumable (just run it again tomorrow).

Days that OpenSky can't have yet (today or later, UTC) are dropped with a warning.

Exit codes: 0 ok, 1 error, 2 stopped to protect API credits, 3 data looks incomplete.

Usage:
    python -m extract.extract_flights --date 2026-12-20
    python -m extract.extract_flights --start 2026-12-01 --end 2026-12-20
    python -m extract.extract_flights --date 2026-12-20 --min-completeness 0.5
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import statistics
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
EXIT_INCOMPLETE = 3  # extracted, but counts look like OpenSky hasn't finished publishing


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


def clamp_days(days: list[date], today: date | None = None) -> list[date]:
    """Drop days that OpenSky can't have yet (today or later, UTC) and log it.

    OpenSky builds flights in a nightly batch, so the latest complete day is yesterday (UTC).
    A range like "last 7 days up to today" is clamped instead of rejected.
    """
    latest_allowed = (today or datetime.now(UTC).date()) - timedelta(days=1)
    kept = [d for d in days if d <= latest_allowed]
    dropped = len(days) - len(kept)
    if dropped:
        log.warning(
            "Clamped end date to %s (yesterday, UTC): skipped %d day(s) that OpenSky has not "
            "published yet", latest_allowed, dropped,
        )
    return kept


def record_counts(day: date, airport: str) -> int | None:
    """Arrivals + departures stored for an airport-day, or None if not fully extracted."""
    total = 0
    for direction in config.DIRECTIONS:
        path = raw_path(day, airport, direction)
        if not path.exists():
            return None
        total += json.loads(path.read_text())["record_count"]
    return total


def incomplete_airports(
    day: date, airports: list[str], min_ratio: float, lookback_days: int = 7
) -> dict[str, tuple[int, float]]:
    """Airports whose count for `day` is below `min_ratio` x their median over the previous
    `lookback_days` extracted days. Catches a day that OpenSky has only partly published.
    Airports with fewer than 3 baseline days are not checked (not enough history)."""
    flagged: dict[str, tuple[int, float]] = {}
    for airport in airports:
        current = record_counts(day, airport)
        history = [
            n for i in range(1, lookback_days + 1)
            if (n := record_counts(day - timedelta(days=i), airport)) is not None
        ]
        if current is None or len(history) < 3:
            continue
        baseline = statistics.median(history)
        if baseline > 0 and current < min_ratio * baseline:
            flagged[airport] = (current, baseline)
    return flagged


def extract(
    days: list[date],
    airports: list[str],
    force: bool = False,
    min_completeness: float | None = None,
) -> int:
    """Extract all (day, airport, direction) combinations. Returns an exit code."""
    days = clamp_days(days)
    if not days:
        log.error("No days left to extract after clamping – all requested days are in the "
                  "future or today (UTC).")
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
        return check_completeness(days, airports, min_completeness)
    if needed > config.DAILY_CREDIT_LIMIT - config.CREDIT_SAFETY_BUFFER:
        log.warning("This needs more than one day's credits. It will stop at the safety "
                    "buffer; re-run tomorrow to resume (finished files are skipped).")

    if not (config.OPENSKY_CLIENT_ID and config.OPENSKY_CLIENT_SECRET):
        log.error("OPENSKY_CLIENT_ID / OPENSKY_CLIENT_SECRET missing – see .env.example")
        return EXIT_ERROR
    client = OpenSkyClient(
        config.OPENSKY_CLIENT_ID, config.OPENSKY_CLIENT_SECRET,
        state_path=config.CREDIT_STATE_PATH,
    )
    try:
        client.check_budget()  # uses the persisted balance: may stop before any call
    except CreditBudgetExhausted as exc:
        log.warning("Not starting – protecting credits: %s", exc)
        return EXIT_PARTIAL_CREDITS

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
    return check_completeness(days, airports, min_completeness)


def quarantine(day: date, airport: str) -> None:
    """Move an airport-day's raw files aside (kept as evidence). The loader only reads
    date=*/*.json, so they are no longer loaded, and plan_tasks will re-download them."""
    for direction in config.DIRECTIONS:
        path = raw_path(day, airport, direction)
        if path.exists():
            dest = path.parent / "_incomplete" / path.name
            dest.parent.mkdir(exist_ok=True)
            os.replace(path, dest)
            log.warning("Quarantined %s -> %s", path.name, dest.relative_to(path.parent.parent))


def direction_counts(day: date, airport: str, folder: str = "") -> dict[str, int] | None:
    """record_count per direction for an airport-day (in `_incomplete/` if folder is set)."""
    counts = {}
    for direction in config.DIRECTIONS:
        path = raw_path(day, airport, direction)
        path = path.parent / folder / path.name if folder else path
        if not path.exists():
            return None
        counts[direction] = json.loads(path.read_text())["record_count"]
    return counts


def is_stable_low(day: date, airport: str) -> bool:
    """True if the fresh download has exactly the same counts as the quarantined one.

    The gate exists to catch a day that OpenSky is *still publishing*. If two downloads
    taken an hour or more apart are identical, publishing has finished: the low number
    is a real coverage gap (e.g. receivers offline), and retrying again cannot fix it."""
    previous = direction_counts(day, airport, folder="_incomplete")
    return previous is not None and previous == direction_counts(day, airport)


def check_completeness(days: list[date], airports: list[str], min_ratio: float | None) -> int:
    if min_ratio is None:
        return EXIT_OK
    problems: dict[date, dict[str, tuple[int, float]]] = {}
    for day in days:
        for airport, (current, baseline) in incomplete_airports(day, airports, min_ratio).items():
            if is_stable_low(day, airport):
                log.warning(
                    "%s %s is low (%d vs recent median %.0f) but identical to the previous "
                    "download, so OpenSky has finished publishing it. Accepting it as a "
                    "coverage gap; mart_data_coverage will flag it.",
                    day, airport, current, baseline,
                )
                for direction in config.DIRECTIONS:
                    old = raw_path(day, airport, direction)
                    (old.parent / "_incomplete" / old.name).unlink()
                continue
            problems.setdefault(day, {})[airport] = (current, baseline)
    for day, flagged in problems.items():
        for airport, (current, baseline) in flagged.items():
            log.error("%s %s looks incomplete: %d records vs recent median %.0f (< %.0f%%)",
                      day, airport, current, baseline, min_ratio * 100)
            quarantine(day, airport)
    if problems:
        log.error("Data may not be fully published yet. Suspicious files were moved to "
                  "_incomplete/; re-running re-downloads only those airport-days. If the "
                  "re-download is identical, it is accepted as a coverage gap.")
        return EXIT_INCOMPLETE
    log.info("Completeness check passed (threshold %.0f%% of recent median).", min_ratio * 100)
    return EXIT_OK


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Extract OpenSky flights to raw JSON.")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--date", type=date.fromisoformat, help="single UTC day, YYYY-MM-DD")
    g.add_argument("--start", type=date.fromisoformat, help="first UTC day of a range")
    p.add_argument("--end", type=date.fromisoformat, help="last UTC day of a range (inclusive)")
    p.add_argument("--airports", nargs="+", default=list(config.AIRPORTS))
    p.add_argument("--force", action="store_true", help="re-download files that already exist")
    p.add_argument(
        "--min-completeness", type=float, default=None, metavar="RATIO",
        help="fail (exit 3) if an airport-day has fewer records than RATIO x its recent median",
    )
    args = p.parse_args(argv)
    if args.start and not args.end:
        p.error("--start requires --end")
    return args


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args(argv)
    days = [args.date] if args.date else date_range(args.start, args.end)
    return extract(days, args.airports, force=args.force, min_completeness=args.min_completeness)


if __name__ == "__main__":
    sys.exit(main())
