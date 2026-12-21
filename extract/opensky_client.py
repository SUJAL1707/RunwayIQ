"""Small OpenSky REST client: OAuth2 token handling, retries and credit tracking."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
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
class OpenSkyClient:
    client_id: str
    client_secret: str
    safety_buffer: int = config.CREDIT_SAFETY_BUFFER
    max_retries: int = 3
    # Last value of the X-Rate-Limit-Remaining header; None until the first call.
    credits_remaining: int | None = None
    calls_made: int = 0
    _token: str | None = field(default=None, repr=False)
    _token_expires_at: float = 0.0
    _session: requests.Session = field(default_factory=requests.Session, repr=False)

    # ---- auth --------------------------------------------------------------
    def _get_token(self) -> str:
        """OAuth2 client-credentials: exchange id+secret for a bearer token (~30 min TTL).
        Cached and refreshed one minute before expiry."""
        if self._token and time.time() < self._token_expires_at - 60:
            return self._token
        resp = self._session.post(
            config.OPENSKY_TOKEN_URL,
            data={
                "grant_type": "client_credentials",
                "client_id": self.client_id,
                "client_secret": self.client_secret,
            },
            timeout=30,
        )
        if resp.status_code != 200:
            raise OpenSkyError(f"Token request failed: HTTP {resp.status_code}")
        payload = resp.json()
        self._token = payload["access_token"]
        self._token_expires_at = time.time() + int(payload.get("expires_in", 1800))
        log.info("Obtained OpenSky access token")
        return self._token

    # ---- credits -----------------------------------------------------------
    def _check_budget(self) -> None:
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

    # ---- flights -----------------------------------------------------------
    def get_flights(self, direction: str, airport: str, begin: int, end: int) -> FlightsResponse:
        """GET /flights/arrival|departure for one airport and a [begin, end) unix window."""
        if direction not in config.DIRECTIONS:
            raise ValueError(f"direction must be one of {config.DIRECTIONS}")

        url = f"{config.OPENSKY_API_BASE}/flights/{direction}"
        params = {"airport": airport, "begin": begin, "end": end}

        for attempt in range(1, self.max_retries + 1):
            self._check_budget()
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
                raise CreditBudgetExhausted(
                    f"OpenSky returned 429 (daily credits used up); retry after {retry_after}s"
                )
            log.warning(
                "%s %s attempt %d: HTTP %d", direction, airport, attempt, resp.status_code
            )
            time.sleep(2**attempt)

        raise OpenSkyError(f"Giving up on {direction} {airport} after {self.max_retries} tries")
