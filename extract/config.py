"""Central configuration for the extract/load layer."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

# Airports tracked (chosen after the Phase 0 coverage check – see README).
AIRPORTS: dict[str, str] = {
    "VIDP": "Delhi",
    "VABB": "Mumbai",
    "VOBL": "Bengaluru",
    "VOMM": "Chennai",
    "VECC": "Kolkata",
    "VAAH": "Ahmedabad",
    "VOCI": "Kochi",
}
DIRECTIONS: tuple[str, ...] = ("arrival", "departure")

# Paths (override the data folder with RUNWAYIQ_DATA_DIR, e.g. in tests or CI).
DATA_DIR = Path(os.getenv("RUNWAYIQ_DATA_DIR", PROJECT_ROOT / "data"))
RAW_DIR = DATA_DIR / "raw" / "opensky"
REFERENCE_DIR = DATA_DIR / "reference"
# Last known OpenSky credit balance, shared between runs (see opensky_client.CreditState).
CREDIT_STATE_PATH = DATA_DIR / "state" / "opensky_credits.json"
DUCKDB_PATH = Path(os.getenv("RUNWAYIQ_DUCKDB_PATH", DATA_DIR / "runwayiq.duckdb"))

# OpenSky API
OPENSKY_API_BASE = "https://opensky-network.org/api"
OPENSKY_TOKEN_URL = (
    "https://auth.opensky-network.org/auth/realms/opensky-network"
    "/protocol/openid-connect/token"
)
OPENSKY_CLIENT_ID = os.getenv("OPENSKY_CLIENT_ID")
OPENSKY_CLIENT_SECRET = os.getenv("OPENSKY_CLIENT_SECRET")

# Credit budget. Measured in Phase 0: one airport-day call to /flights/* costs 30 credits,
# and a registered account gets 4,000 credits/day.
CREDITS_PER_CALL = 30
DAILY_CREDIT_LIMIT = 4000
# Never spend below this many remaining credits (leaves room for manual checks / retries).
CREDIT_SAFETY_BUFFER = int(os.getenv("RUNWAYIQ_CREDIT_BUFFER", "300"))

# Reference data
OURAIRPORTS_URL = "https://davidmegginson.github.io/ourairports-data/airports.csv"
