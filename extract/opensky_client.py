"""Small OpenSky REST client: OAuth2 token handling, retries and credit tracking."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import requests

from extract import config

log = logging.getLogger(__name__)


class OpenSkyError(RuntimeError):
    """Unrecoverable API problem (bad credentials, repeated server errors)."""


class CreditBudgetExhausted(RuntimeError):
    """Raised *before* a call that would take us below the credit safety buffer,
    or when OpenSky answers 429 (daily limit hit)."""


@dataclass
class FlightsResponse:
    flights: list[dict[str, Any]]
    http_status: int
    credits_remaining: int | None


@dataclass
class CreditState:
    """Last known credit balance, persisted to a small JSON file between runs.

    Without this, every new process (e.g. every Airflow backfill run) would have to spend
    one call just to learn that credits are low. Assumption: a saved balance is only trusted
    on the same UTC day it was observed (credits reset daily); a 429's Retry-After is
    trusted until it expires.
    """

    path: Path

    def load(self) -> tuple[int | None, datetime | None]:
        try:
            doc = json.loads(self.path.read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            return None, None
        now = datetime.now(UTC)
        observed = datetime.fromisoformat(doc["observed_at"])
        remaining = doc.get("credits_remaining") if observed.date() == now.date() else None
        blocked = doc.get("blocked_until")
        blocked_until = datetime.fromisoformat(blocked) if blocked else None
        if blocked_until and blocked_until <= now:
            blocked_until = None
        return remaining, blocked_until

    def save(self, remaining: int | None, blocked_until: datetime | None = None) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps({
            "credits_remaining": remaining,
            "observed_at": datetime.now(UTC).isoformat(),
            "blocked_until": blocked_until.isoformat() if blocked_until else None,
        }))
        tmp.replace(self.path)


@dataclass
class OpenSkyClient:
    client_id: str
    client_secret: str
    safety_buffer: int = config.CREDIT_SAFETY_BUFFER
    max_retries: int = 3
    # Where to persist the credit balance between runs (None = don't persist, e.g. tests).
    state_path: Path | None = None
    # Last value of the X-Rate-Limit-Remaining header; None until known.
    credits_remaining: int | None = None
    blocked_until: datetime | None = None
    calls_made: int = 0
    _token: str | None = field(default=None, repr=False)
    _token_expires_at: float = 0.0
    _session: requests.Session = field(default_factory=requests.Session, repr=False)

    def __post_init__(self) -> None:
        self._state = CreditState(self.state_path) if self.state_path else None
        if self._state and self.credits_remaining is None:
            self.credits_remaining, self.blocked_until = self._state.load()
            if self.credits_remaining is not None or self.blocked_until:
                log.info("Loaded credit state: %s credits left, blocked until %s",
                         self.credits_remaining, self.blocked_until)

    # ---- auth --------------------------------------------------------------
    def _get_token(self) -> str:
        """OAuth2 client-credentials: exchange id+secret for a bearer token (~30 min TTL).
        Cached and refreshed one minute before expiry."""
        if self._token and time.time() < self._token_expires_at - 60:
            return self._token
        try:
            resp = self._session.post(
                config.OPENSKY_TOKEN_URL,
                data={
                    "grant_type": "client_credentials",
                    "client_id": self.client_id,
                    "client_secret": self.client_secret,
                },
                timeout=30,
            )
        except requests.RequestException as exc:
            raise OpenSkyError(f"Token request failed: {exc}") from exc
        if resp.status_code != 200:
            raise OpenSkyError(f"Token request failed: HTTP {resp.status_code}")
        payload = resp.json()
        self._token = payload["access_token"]
        self._token_expires_at = time.time() + int(payload.get("expires_in", 1800))
        log.info("Obtained OpenSky access token")
        return self._token

    # ---- credits -----------------------------------------------------------
    def check_budget(self) -> None:
        if self.blocked_until and datetime.now(UTC) < self.blocked_until:
            raise CreditBudgetExhausted(f"OpenSky rate limit active until {self.blocked_until}")
        if self.credits_remaining is None:
            return  # unknown until the first response tells us
        if self.credits_remaining - config.CREDITS_PER_CALL < self.safety_buffer:
            raise CreditBudgetExhausted(
                f"{self.credits_remaining} credits left; next call would go below the "
                f"safety buffer of {self.safety_buffer}"
            )

    def _record_credits(self, resp: requests.Response) -> None:
        header = resp.headers.get("X-Rate-Limit-Remaining")
        if header is not None and header.isdigit():
            self.credits_remaining = int(header)
            if self._state:
                self._state.save(self.credits_remaining)

    # ---- flights -----------------------------------------------------------
    def get_flights(self, direction: str, airport: str, begin: int, end: int) -> FlightsResponse:
        """GET /flights/arrival|departure for one airport and a [begin, end) unix window."""
        if direction not in config.DIRECTIONS:
            raise ValueError(f"direction must be one of {config.DIRECTIONS}")

        url = f"{config.OPENSKY_API_BASE}/flights/{direction}"
        params = {"airport": airport, "begin": begin, "end": end}

        for attempt in range(1, self.max_retries + 1):
            self.check_budget()
            headers = {"Authorization": f"Bearer {self._get_token()}"}
            try:
                resp = self._session.get(url, params=params, headers=headers, timeout=60)
            except requests.RequestException as exc:
                log.warning("%s %s attempt %d failed: %s", direction, airport, attempt, exc)
                time.sleep(2**attempt)
                continue

            self.calls_made += 1
            self._record_credits(resp)

            if resp.status_code == 200:
                return FlightsResponse(resp.json(), 200, self.credits_remaining)
            if resp.status_code == 404:  # OpenSky's way of saying "no flights"
                return FlightsResponse([], 404, self.credits_remaining)
            if resp.status_code == 401:  # token may have expired early – refresh once
                self._token = None
                if attempt < self.max_retries:
                    continue
            if resp.status_code in (401, 403):
                raise OpenSkyError(f"HTTP {resp.status_code}: check OpenSky credentials in .env")
            if resp.status_code == 429:
                retry_after = resp.headers.get("X-Rate-Limit-Retry-After-Seconds")
                if retry_after and retry_after.isdigit():
                    self.blocked_until = datetime.now(UTC) + timedelta(seconds=int(retry_after))
                    if self._state:
                        self._state.save(0, self.blocked_until)
                raise CreditBudgetExhausted(
                    f"OpenSky returned 429 (daily credits used up); retry after {retry_after}s"
                )
            log.warning(
                "%s %s attempt %d: HTTP %d", direction, airport, attempt, resp.status_code
            )
            time.sleep(2**attempt)

        raise OpenSkyError(f"Giving up on {direction} {airport} after {self.max_retries} tries")
