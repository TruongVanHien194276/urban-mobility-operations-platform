import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from urban_mobility.ingest import fetch_json as fetch_module
from urban_mobility.ingest import gbfs, weather
from urban_mobility.ingest.fetch_json import FetchResult


def test_fetch_json_retries_temporary_error(monkeypatch) -> None:
    attempts = 0

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(503, request=request)
        return httpx.Response(200, request=request, json={"ok": True})

    real_client = httpx.Client

    def client_factory(**kwargs):
        return real_client(transport=httpx.MockTransport(handle), **kwargs)

    monkeypatch.setattr(fetch_module.httpx, "Client", client_factory)
    monkeypatch.setattr(fetch_module.time, "sleep", lambda _: None)

    result = fetch_module.fetch_json("https://example.test/feed")

    assert result.payload == {"ok": True}
    assert attempts == 2


def test_status_dedupes_and_marks_late_feed(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setattr(gbfs, "RAW_ROOT", tmp_path / "gbfs")
    feed_epoch = 1_700_000_000
    fetched_at = datetime.fromtimestamp(feed_epoch + 600, UTC)
    payload = {
        "last_updated": feed_epoch,
        "ttl": 60,
        "data": {
            "stations": [
                {
                    "station_id": "S1",
                    "last_reported": feed_epoch - 60,
                    "num_bikes_available": 3,
                    "num_docks_available": 5,
                    "is_renting": True,
                    "is_returning": True,
                }
            ]
        },
    }
    fetched = FetchResult(payload=payload, fetched_at_utc=fetched_at, latency_ms=12)
    info = {
        "S1": gbfs.StationInfo(
            station_id="S1",
            name="Test station",
            lat=40.0,
            lon=-73.0,
            capacity=10,
        )
    }
    seen: set[str] = set()

    first = gbfs.save_status(fetched, "https://example.test/status", info, seen, None)
    second = gbfs.save_status(fetched, "https://example.test/status", info, seen, feed_epoch)

    assert first["status"] == "WRITTEN"
    assert first["feed_late"] is True
    assert first["station_late_rows"] == 1
    assert first["capacity_gap_rows"] == 1
    assert second["status"] == "SKIPPED"
    assert len(list((tmp_path / "gbfs").glob("station_status/date=*/snapshot=*"))) == 1


def test_weather_rerun_ignores_response_generation_time(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setattr(weather, "ROOT", tmp_path / "weather")
    generation_times = iter([0.1, 0.2])

    def fake_fetch(url: str) -> FetchResult:
        hours = [f"2026-02-01T{hour:02d}:00" for hour in range(24)]
        payload = {
            "utc_offset_seconds": 0,
            "generationtime_ms": next(generation_times),
            "hourly": {
                "time": hours,
                "temperature_2m": [1.0] * 24,
                "precipitation": [0.0] * 24,
                "wind_speed_10m": [5.0] * 24,
            },
        }
        return FetchResult(payload, datetime(2026, 2, 2, tzinfo=UTC), 5)

    monkeypatch.setattr(weather, "fetch_json", fake_fetch)
    monkeypatch.setattr(sys, "argv", ["weather", "--date", "2026-02-01"])

    weather.main()
    weather.main()

    day_dir = tmp_path / "weather" / "date=2026-02-01"
    assert len(list(day_dir.glob("version=*"))) == 1
    pointer = json.loads((day_dir / "current.json").read_text())
    manifest = json.loads((day_dir / pointer["version"] / "manifest.json").read_text())
    assert manifest["rows"] == 24


def test_network_failure_keeps_published_partition(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setattr(gbfs, "RAW_ROOT", tmp_path / "gbfs")
    published = gbfs.RAW_ROOT / "station_status" / "date=2026-12-03" / "snapshot=old"
    published.mkdir(parents=True)
    manifest = published / "manifest.json"
    manifest.write_text('{"status":"published"}\n')

    def fail_fetch(url: str) -> FetchResult:
        raise RuntimeError("FETCH_FAILED")

    monkeypatch.setattr(gbfs, "fetch_json", fail_fetch)
    monkeypatch.setattr(sys, "argv", ["gbfs", "--once"])

    with pytest.raises(RuntimeError, match="FETCH_FAILED"):
        gbfs.main()

    assert manifest.read_text() == '{"status":"published"}\n'
    assert not list(gbfs.RAW_ROOT.rglob(".stage-*"))
