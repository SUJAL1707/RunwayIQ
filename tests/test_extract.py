"""Unit tests for extraction + loading. No network calls: the API is faked."""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import pytest

from extract import config, extract_flights, load_raw
from extract.opensky_client import CreditBudgetExhausted, OpenSkyClient, OpenSkyError

FLIGHT = {
    "icao24": "800abc",
    "firstSeen": 1797724800,
    "estDepartureAirport": "VABB",
    "lastSeen": 1797732000,
    "estArrivalAirport": "VIDP",
    "callsign": "IGO123  ",
    "estDepartureAirportHorizDistance": 1200,
    "estDepartureAirportVertDistance": 40,
    "estArrivalAirportHorizDistance": 900,
    "estArrivalAirportVertDistance": 30,
    "departureAirportCandidatesCount": 1,
    "arrivalAirportCandidatesCount": 2,
}


@pytest.fixture()
def data_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "raw" / "opensky")
    return tmp_path


def write_raw(day: date, airport: str, direction: str, flights: list[dict]) -> Path:
    path = extract_flights.raw_path(day, airport, direction)
    begin, end = extract_flights.day_window(day)
    extract_flights.write_json_atomic(path, {
        "airport": airport, "direction": direction, "flight_date": day.isoformat(),
        "window_begin": begin, "window_end": end, "extracted_at": "2026-12-21T00:00:00+00:00",
        "http_status": 200 if flights else 404, "record_count": len(flights),
        "credits_remaining_after": 3000, "flights": flights,
    })
    return path


# ---- helpers ------------------------------------------------------------------
def test_day_window_is_one_utc_day() -> None:
    begin, end = extract_flights.day_window(date(2026, 12, 20))
    assert begin == 1797724800  # 2026-12-20T00:00:00Z
    assert end - begin == 86_400


def test_date_range_inclusive_and_validated() -> None:
    assert extract_flights.date_range(date(2026, 12, 1), date(2026, 12, 3)) == [
        date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3)]
    with pytest.raises(ValueError):
        extract_flights.date_range(date(2026, 12, 3), date(2026, 12, 1))


def test_plan_skips_existing_files_unless_forced(data_dir: Path) -> None:
    day = date(2026, 12, 20)
    write_raw(day, "VIDP", "arrival", [FLIGHT])
    pending = extract_flights.plan_tasks([day], ["VIDP"], force=False)
    assert [t.direction for t in pending] == ["departure"]
    assert len(extract_flights.plan_tasks([day], ["VIDP"], force=True)) == 2


def test_extract_refuses_today(data_dir: Path) -> None:
    from datetime import UTC, datetime
    today = datetime.now(UTC).date()
    assert extract_flights.extract([today], ["VIDP"]) == extract_flights.EXIT_ERROR


# ---- loading ------------------------------------------------------------------
def test_load_is_idempotent(data_dir: Path) -> None:
    day = date(2026, 12, 20)
    db = data_dir / "test.duckdb"
    files = [write_raw(day, "VIDP", "arrival", [FLIGHT, {**FLIGHT, "icao24": "800def"}]),
             write_raw(day, "VIDP", "departure", [])]

    load_raw.load(files, db)
    load_raw.load(files, db)  # second run must not duplicate

    with load_raw.connect(db) as con:
        assert con.execute("SELECT count(*) FROM raw.opensky_flights").fetchone()[0] == 2
        reqs = con.execute(
            "SELECT direction, record_count FROM raw.opensky_requests ORDER BY direction"
        ).fetchall()
        row = con.execute(
            "SELECT callsign, est_departure_airport, first_seen FROM raw.opensky_flights LIMIT 1"
        ).fetchone()
    # The empty departure call is still recorded – "zero flights" != "not extracted".
    assert reqs == [("arrival", 2), ("departure", 0)]
    assert row == ("IGO123  ", "VABB", 1797724800)  # raw keeps values untouched


def test_reload_replaces_changed_slice(data_dir: Path) -> None:
    day = date(2026, 12, 20)
    db = data_dir / "test.duckdb"
    path = write_raw(day, "VIDP", "arrival", [FLIGHT, {**FLIGHT, "icao24": "800def"}])
    load_raw.load([path], db)
    write_raw(day, "VIDP", "arrival", [FLIGHT])  # re-extracted with fewer rows
    load_raw.load([path], db)
    with load_raw.connect(db) as con:
        assert con.execute("SELECT count(*) FROM raw.opensky_flights").fetchone()[0] == 1


# ---- client credit logic -----------------------------------------------------
class FakeResponse:
    def __init__(self, status: int, body: object = None, headers: dict | None = None):
        self.status_code = status
        self._body = body
        self.headers = headers or {}

    def json(self) -> object:
        return self._body


class FakeSession:
    def __init__(self, responses: list[FakeResponse]):
        self.responses = responses
        self.get_calls = 0

    def post(self, *args, **kwargs) -> FakeResponse:
        return FakeResponse(200, {"access_token": "t", "expires_in": 1800})

    def get(self, *args, **kwargs) -> FakeResponse:
        self.get_calls += 1
        return self.responses.pop(0)


def make_client(responses: list[FakeResponse], buffer: int = 300) -> OpenSkyClient:
    return OpenSkyClient("id", "secret", safety_buffer=buffer,
                         _session=FakeSession(responses))  # type: ignore[arg-type]


def test_client_tracks_credits_and_treats_404_as_empty() -> None:
    client = make_client([
        FakeResponse(200, [FLIGHT], {"X-Rate-Limit-Remaining": "3970"}),
        FakeResponse(404, None, {"X-Rate-Limit-Remaining": "3940"}),
    ])
    assert len(client.get_flights("arrival", "VIDP", 0, 1).flights) == 1
    empty = client.get_flights("departure", "VIDP", 0, 1)
    assert empty.flights == [] and empty.http_status == 404
    assert client.credits_remaining == 3940


def test_client_stops_before_crossing_safety_buffer() -> None:
    client = make_client([FakeResponse(200, [], {"X-Rate-Limit-Remaining": "320"})], buffer=300)
    client.get_flights("arrival", "VIDP", 0, 1)  # 320 left; next call would leave 290
    with pytest.raises(CreditBudgetExhausted):
        client.get_flights("departure", "VIDP", 0, 1)
    assert client._session.get_calls == 1  # the second request was never sent


def test_client_429_and_403() -> None:
    with pytest.raises(CreditBudgetExhausted):
        make_client([FakeResponse(429)]).get_flights("arrival", "VIDP", 0, 1)
    with pytest.raises(OpenSkyError):
        make_client([FakeResponse(403)]).get_flights("arrival", "VIDP", 0, 1)


def test_raw_file_is_valid_json(data_dir: Path) -> None:
    path = write_raw(date(2026, 12, 20), "VOBL", "arrival", [FLIGHT])
    assert json.loads(path.read_text())["record_count"] == 1
    assert not list(path.parent.glob("*.tmp"))  # atomic write leaves no temp files


# ---- Phase 4 additions: clamping, completeness, persisted credit state ---------
def test_clamp_drops_today_and_future_but_keeps_past() -> None:
    today = date(2026, 12, 24)
    days = extract_flights.date_range(date(2026, 12, 21), date(2026, 12, 25))
    assert extract_flights.clamp_days(days, today=today) == [
        date(2026, 12, 21), date(2026, 12, 22), date(2026, 12, 23)]


def test_completeness_flags_airport_far_below_its_median(data_dir: Path) -> None:
    target = date(2026, 12, 20)
    for i in range(1, 6):  # 5 normal days of history: 100 arrivals + 100 departures
        for direction in config.DIRECTIONS:
            write_raw(target - timedelta(days=i), "VIDP", direction, [FLIGHT] * 100)
    write_raw(target, "VIDP", "arrival", [FLIGHT] * 40)
    write_raw(target, "VIDP", "departure", [FLIGHT] * 40)  # 80 vs median 200
    assert extract_flights.incomplete_airports(target, ["VIDP"], 0.5) == {"VIDP": (80, 200)}
    assert extract_flights.incomplete_airports(target, ["VIDP"], 0.3) == {}
    assert extract_flights.check_completeness([target], ["VIDP"], 0.5) == \
        extract_flights.EXIT_INCOMPLETE


def test_completeness_skips_airports_without_history(data_dir: Path) -> None:
    day = date(2026, 12, 20)
    write_raw(day, "VOCI", "arrival", [])
    write_raw(day, "VOCI", "departure", [])
    assert extract_flights.incomplete_airports(day, ["VOCI"], 0.5) == {}


def test_credit_state_persists_and_blocks_next_process(tmp_path: Path) -> None:
    state = tmp_path / "credits.json"
    session = FakeSession([FakeResponse(200, [], {"X-Rate-Limit-Remaining": "310"})])
    first = OpenSkyClient("id", "s", safety_buffer=300, state_path=state, _session=session)
    first.get_flights("arrival", "VIDP", 0, 1)
    # A brand-new client (e.g. the next Airflow run) knows the balance without calling.
    second = OpenSkyClient("id", "s", safety_buffer=300, state_path=state,
                           _session=FakeSession([]))
    assert second.credits_remaining == 310
    with pytest.raises(CreditBudgetExhausted):
        second.check_budget()


def test_429_sets_blocked_until(tmp_path: Path) -> None:
    state = tmp_path / "credits.json"
    client = OpenSkyClient("id", "s", state_path=state, _session=FakeSession(
        [FakeResponse(429, None, {"X-Rate-Limit-Retry-After-Seconds": "3600"})]))
    with pytest.raises(CreditBudgetExhausted):
        client.get_flights("arrival", "VIDP", 0, 1)
    later = OpenSkyClient("id", "s", state_path=state, _session=FakeSession([]))
    assert later.blocked_until is not None
    with pytest.raises(CreditBudgetExhausted):
        later.check_budget()


def test_incomplete_files_are_quarantined_and_replanned(data_dir: Path) -> None:
    target = date(2026, 12, 20)
    for i in range(1, 4):
        for direction in config.DIRECTIONS:
            write_raw(target - timedelta(days=i), "VIDP", direction, [FLIGHT] * 100)
    for direction in config.DIRECTIONS:
        write_raw(target, "VIDP", direction, [FLIGHT] * 10)
    assert extract_flights.check_completeness([target], ["VIDP"], 0.5) == \
        extract_flights.EXIT_INCOMPLETE
    arrival = extract_flights.raw_path(target, "VIDP", "arrival")
    assert not arrival.exists()
    assert (arrival.parent / "_incomplete" / arrival.name).exists()
    # Without --force, the next attempt re-downloads exactly the quarantined files.
    assert len(extract_flights.plan_tasks([target], ["VIDP"], force=False)) == 2


def test_token_network_error_becomes_opensky_error() -> None:
    import requests as rq

    class DownSession(FakeSession):
        def post(self, *args, **kwargs):
            raise rq.ConnectionError("network down")

    client = OpenSkyClient("id", "s", _session=DownSession([]))  # type: ignore[arg-type]
    with pytest.raises(OpenSkyError, match="Token request failed"):
        client.get_flights("arrival", "VIDP", 0, 1)


def test_identical_redownload_is_accepted_as_coverage_gap(data_dir: Path) -> None:
    target = date(2026, 12, 20)
    for i in range(1, 4):
        for direction in config.DIRECTIONS:
            write_raw(target - timedelta(days=i), "VAAH", direction, [FLIGHT] * 100)
    for direction in config.DIRECTIONS:
        write_raw(target, "VAAH", direction, [FLIGHT] * 10)
    # 1st check: low -> quarantined, retry needed.
    assert extract_flights.check_completeness([target], ["VAAH"], 0.5) == \
        extract_flights.EXIT_INCOMPLETE
    # Retry downloads the same counts -> publishing has finished: accept, don't retry forever.
    for direction in config.DIRECTIONS:
        write_raw(target, "VAAH", direction, [FLIGHT] * 10)
    assert extract_flights.check_completeness([target], ["VAAH"], 0.5) == \
        extract_flights.EXIT_OK
    arrival = extract_flights.raw_path(target, "VAAH", "arrival")
    assert arrival.exists() and not (arrival.parent / "_incomplete" / arrival.name).exists()


def test_changed_redownload_is_still_treated_as_publishing(data_dir: Path) -> None:
    target = date(2026, 12, 20)
    for i in range(1, 4):
        for direction in config.DIRECTIONS:
            write_raw(target - timedelta(days=i), "VAAH", direction, [FLIGHT] * 100)
    for count in (10, 20):  # the count grew between downloads -> still being published
        for direction in config.DIRECTIONS:
            write_raw(target, "VAAH", direction, [FLIGHT] * count)
        assert extract_flights.check_completeness([target], ["VAAH"], 0.5) == \
            extract_flights.EXIT_INCOMPLETE
