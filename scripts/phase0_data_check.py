"""Phase 0 – data availability check for RunwayIQ.

Calls the OpenSky Network `/flights/arrival` and `/flights/departure`
endpoints for a set of Indian airports, one UTC day at a time, and reports
how many flights come back plus a few data-quality signals.

Standard library only, so it runs before the project venv exists:

    python3.12 scripts/phase0_data_check.py --days 3

Credentials are read from a `.env` file in the project root
(OPENSKY_CLIENT_ID / OPENSKY_CLIENT_SECRET). Without them it falls back to
anonymous access, which has a much smaller daily credit allowance.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

API_BASE = "https://opensky-network.org/api"
TOKEN_URL = (
    "https://auth.opensky-network.org/auth/realms/opensky-network"
    "/protocol/openid-connect/token"
)

AIRPORTS: dict[str, str] = {
    "VAPO": "Pune",
    "VABB": "Mumbai",
    "VIDP": "Delhi",
    "VOBL": "Bengaluru",
    "VOMM": "Chennai",
    "VOHS": "Hyderabad",
    "VECC": "Kolkata",
}
# ICAO prefixes used by Indian airports (VA = west, VE = east, VI = north, VO = south).
INDIAN_ICAO_PREFIXES = ("VA", "VE", "VI", "VO")
# Stop making calls if the API reports fewer credits than this.
MIN_CREDITS_BUFFER = 200

log = logging.getLogger("phase0")


def load_dotenv(path: Path) -> None:
    """Tiny .env reader (KEY=VALUE lines) so we need no third-party package."""
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def get_token(client_id: str, client_secret: str) -> str:
    """OAuth2 client-credentials flow: swap id+secret for a short-lived bearer token."""
    body = urllib.parse.urlencode(
        {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        }
    ).encode()
    req = urllib.request.Request(TOKEN_URL, data=body, method="POST")
    req.add_header("Content-Type", "application/x-www-form-urlencoded")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)["access_token"]


@dataclass
class CallResult:
    flights: list[dict[str, Any]] = field(default_factory=list)
    status: int = 0
    credits_remaining: int | None = None


def fetch_flights(
    kind: str, airport: str, begin: int, end: int, token: str | None
) -> CallResult:
    """GET /flights/{arrival|departure}. OpenSky returns 404 when there are no flights."""
    query = urllib.parse.urlencode({"airport": airport, "begin": begin, "end": end})
    req = urllib.request.Request(f"{API_BASE}/flights/{kind}?{query}")
    if token:
        req.add_header("Authorization", f"Bearer {token}")

    for attempt in range(1, 4):
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                credits = resp.headers.get("X-Rate-Limit-Remaining")
                return CallResult(
                    flights=json.load(resp),
                    status=resp.status,
                    credits_remaining=int(credits) if credits else None,
                )
        except urllib.error.HTTPError as exc:
            credits = exc.headers.get("X-Rate-Limit-Remaining")
            remaining = int(credits) if credits else None
            if exc.code == 404:  # "no flights found" – a valid, empty answer
                return CallResult(status=404, credits_remaining=remaining)
            if exc.code in (401, 403):  # auth problems won't fix themselves on retry
                log.error("HTTP %d – this endpoint needs valid OpenSky credentials in .env.",
                          exc.code)
                raise
            if exc.code == 429:
                retry_after = exc.headers.get("X-Rate-Limit-Retry-After-Seconds")
                log.error("Rate limited (429). Retry after %s s. Stopping.", retry_after)
                raise
            log.warning("%s %s attempt %d: HTTP %d", kind, airport, attempt, exc.code)
        except (urllib.error.URLError, TimeoutError) as exc:
            log.warning("%s %s attempt %d: %s", kind, airport, attempt, exc)
        time.sleep(2**attempt)
    raise RuntimeError(f"Giving up on {kind} {airport} after 3 attempts")


def day_windows(days: int) -> list[tuple[datetime, datetime]]:
    """Full UTC days ending at today 00:00 UTC (OpenSky publishes flights in nightly batches)."""
    today = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    return [
        (today - timedelta(days=i + 1), today - timedelta(days=i))
        for i in reversed(range(days))
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--days", type=int, default=3, help="number of past UTC days")
    parser.add_argument("--airports", nargs="*", default=list(AIRPORTS))
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")

    client_id = os.getenv("OPENSKY_CLIENT_ID")
    client_secret = os.getenv("OPENSKY_CLIENT_SECRET")
    token: str | None = None
    if client_id and client_secret:
        token = get_token(client_id, client_secret)
        log.info("Authenticated with OAuth2 client credentials.")
    else:
        log.warning("No credentials in .env – using anonymous access (low credit limit).")

    windows = day_windows(args.days)
    # counts[(airport, kind, day)] = number of flights
    counts: dict[tuple[str, str, str], int] = {}
    total_flights = 0
    both_known = 0
    domestic = 0
    airline_prefixes: Counter[str] = Counter()
    credits: int | None = None

    try:
        for airport in args.airports:
            for start, end in windows:
                for kind in ("arrival", "departure"):
                    if credits is not None and credits < MIN_CREDITS_BUFFER:
                        log.error("Only %d credits left – stopping early.", credits)
                        raise StopIteration
                    res = fetch_flights(
                        kind, airport, int(start.timestamp()), int(end.timestamp()), token
                    )
                    if res.credits_remaining is not None:
                        credits = res.credits_remaining
                    day = start.date().isoformat()
                    counts[(airport, kind, day)] = len(res.flights)
                    log.info("%s %-9s %s -> %4d flights (credits left: %s)",
                             airport, kind, day, len(res.flights), credits)
                    for f in res.flights:
                        total_flights += 1
                        dep, arr = f.get("estDepartureAirport"), f.get("estArrivalAirport")
                        if dep and arr:
                            both_known += 1
                            if dep.startswith(INDIAN_ICAO_PREFIXES) and arr.startswith(
                                INDIAN_ICAO_PREFIXES
                            ):
                                domestic += 1
                        callsign = (f.get("callsign") or "").strip()
                        if len(callsign) >= 3 and callsign[:3].isalpha():
                            airline_prefixes[callsign[:3]] += 1
                    time.sleep(1)  # be polite to a free, community-run API
    except StopIteration:
        pass
    except urllib.error.HTTPError as exc:
        log.error("Stopped on HTTP %d: %s", exc.code, exc.reason)

    # ---- report -------------------------------------------------------
    days = [s.date().isoformat() for s, _ in windows]
    print("\n=== Flights per airport per UTC day (arrivals / departures) ===")
    print(f"{'airport':<16}" + "".join(f"{d:>14}" for d in days) + f"{'avg/day':>12}")
    for airport in args.airports:
        row, totals = [], []
        for d in days:
            a = counts.get((airport, "arrival", d))
            dp = counts.get((airport, "departure", d))
            row.append("-" if a is None else f"{a} / {dp}")
            if a is not None and dp is not None:
                totals.append(a + dp)
        avg = f"{sum(totals) / len(totals):.0f}" if totals else "-"
        label = f"{airport} {AIRPORTS.get(airport, '')}"
        print(f"{label:<16}" + "".join(f"{c:>14}" for c in row) + f"{avg:>12}")

    print("\n=== Data quality ===")
    print(f"Total flight records:              {total_flights}")
    if total_flights:
        print(f"Both origin & destination known:   {both_known / total_flights:.0%}")
        print(f"India-to-India routes (of known):  {domestic / max(both_known, 1):.0%}")
        print(f"Top callsign prefixes:             {airline_prefixes.most_common(8)}")
    print(f"Credits remaining (last call):     {credits}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
