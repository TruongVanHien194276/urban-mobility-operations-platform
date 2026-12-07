import json
from pathlib import Path

import pytest

from urban_mobility.lake import bronze


def write_json(path: Path, payload: dict) -> None:
    """Tạo fixture manifest nhỏ, không cần raw thật hoặc Spark JVM"""

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload) + "\n")


def test_trip_dry_run_reads_current_source_version(monkeypatch, tmp_path, capsys) -> None:
    raw_root = tmp_path / "raw"
    month_dir = raw_root / "trips" / "month=2026-02"

    write_json(
        month_dir / "current.json",
        {
            "version": "version=abc123",
            "source_sha256": "abc123",
        },
    )
    write_json(
        month_dir / "version=abc123" / "manifest.json",
        {
            "row_count": 12,
            "parts": [
                {"file": "part-00000.parquet"},
                {"file": "part-00001.parquet"},
            ],
        },
    )

    monkeypatch.setattr(bronze, "RAW_ROOT", raw_root)

    bronze.print_dry_run("trips", "2026-02", None)
    result = json.loads(capsys.readouterr().out)

    assert result == {
        "mode": "DRY_RUN",
        "source": "trips",
        "month": "2026-02",
        "source_version": "abc123",
        "source_files": 2,
        "expected_rows": 12,
        "target_table": "local.bronze.trips",
    }


def test_weather_dry_run_reads_manifest_without_starting_spark(
    monkeypatch, tmp_path, capsys
) -> None:
    raw_root = tmp_path / "raw"
    day_dir = raw_root / "weather" / "date=2026-02-01"

    write_json(
        day_dir / "current.json",
        {
            "version": "version=weather123",
            "source_sha256": "weather123",
        },
    )
    write_json(
        day_dir / "version=weather123" / "manifest.json",
        {"rows": 24},
    )

    monkeypatch.setattr(bronze, "RAW_ROOT", raw_root)

    bronze.print_dry_run("weather", None, "2026-02-01")
    result = json.loads(capsys.readouterr().out)

    assert result["mode"] == "DRY_RUN"
    assert result["expected_rows"] == 24
    assert result["source_files"] == 1
    assert result["target_table"] == "local.bronze.weather_hourly"


def test_bronze_lock_rejects_second_writer(monkeypatch, tmp_path) -> None:
    """Writer thứ hai phải fail ngay để tránh hai Iceberg commit đè nhau"""

    monkeypatch.setattr(bronze, "LOCK_PATH", tmp_path / "bronze.lock")

    with bronze.bronze_write_lock():
        with pytest.raises(RuntimeError, match="Bronze job khác"):
            with bronze.bronze_write_lock():
                pass


def test_sha256_file_streams_stable_checksum(tmp_path) -> None:
    source = tmp_path / "part.parquet"
    source.write_bytes(b"urban-mobility-bronze")

    assert (
        bronze.sha256_file(source)
        == "0cea2c0964e0daf044a37d43471db745dbc890e57f7b19948f4006bc289d2a73"
    )
