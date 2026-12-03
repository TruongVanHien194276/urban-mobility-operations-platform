import argparse
import hashlib
import json
import os
import shutil
import uuid
from datetime import UTC, date, datetime
from pathlib import Path
from urllib.parse import urlencode

import pyarrow as pa
import pyarrow.parquet as pq

from urban_mobility.ingest.fetch_json import fetch_json

ROOT = Path("data/raw/weather")
BASE_URL = "https://archive-api.open-meteo.com/v1/archive"


# 1 điểm đại diện NYC, giống profile
LATITUDE = 40.7128
LONGITUDE = -74.0060

VARIABLES = ("temperature_2m", "precipitation", "wind_speed_10m")


def optional_float(value: object) -> float | None:
    # Open-Meteo có thể trả null cho 1 giờ thiếu dữ liệu
    return None if value is None else float(value)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    try:
        requested_day = date.fromisoformat(args.date)
    except ValueError as error:
        parser.error(f"Ngày không hợp lệ: {error}")

    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": requested_day.isoformat(),
        "end_date": requested_day.isoformat(),
        "hourly": ",".join(VARIABLES),
        "timezone": "UTC",
    }
    url = f"{BASE_URL}?{urlencode(params)}"

    print(
        json.dumps(
            {
                "date": requested_day.isoformat(),
                "source_url": url,
                "mode": "DRY_RUN" if args.dry_run else "EXECUTE",
            }
        ),
        flush=True,
    )

    if args.dry_run:
        return

    fetched = fetch_json(url)
    payload = fetched.payload

    # API tuần 1 trả timezone="GMT" khi yêu cầu UTC
    # Offset 0 mới là điều kiện quan trọng ở đây
    if payload.get("utc_offset_seconds") != 0:
        raise ValueError("Weather response không ở UTC")

    hourly = payload["hourly"]
    times = hourly["time"]

    if len(times) != 24 or len(set(times)) != 24:
        raise ValueError("Ngày UTC phải có 24 giờ không trùng")

    for variable in VARIABLES:
        if len(hourly[variable]) != len(times):
            raise ValueError(f"Độ dài {variable} không khớp time")

    rows = []

    for index, time_text in enumerate(times):
        timestamp = datetime.fromisoformat(time_text)

        if timestamp.tzinfo is not None:
            raise ValueError("Weather time không đúng dạng UTC đã chọn")

        timestamp = timestamp.replace(tzinfo=UTC)

        if timestamp.date() != requested_day:
            raise ValueError(f"Weather trả giờ ngoài ngày: {time_text}")

        rows.append(
            {
                "hour_utc": timestamp,
                "temperature_2m_c": optional_float(hourly["temperature_2m"][index]),
                "precipitation_mm": optional_float(hourly["precipitation"][index]),
                "wind_speed_10m_kmh": optional_float(hourly["wind_speed_10m"][index]),
                "fetched_at_utc": fetched.fetched_at_utc,
            }
        )

    # generationtime_ms chỉ là thời gian Open-Meteo tạo response
    # Nó thay đổi giữa các request dù 24 dòng thời tiết không đổi
    version_payload = {key: value for key, value in payload.items() if key != "generationtime_ms"}

    # Hash dữ liệu ổn định để chỉ tạo version mới khi reanalysis thực sự đổi
    source_sha = hashlib.sha256(
        json.dumps(version_payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()

    day_dir = ROOT / f"date={requested_day.isoformat()}"
    version = f"version={source_sha[:16]}"
    final = day_dir / version
    day_dir.mkdir(parents=True, exist_ok=True)

    if final.exists():
        status = "SKIPPED"
    else:
        stage = day_dir / f".stage-{uuid.uuid4().hex}"
        stage.mkdir()

        try:
            schema = pa.schema(
                [
                    ("hour_utc", pa.timestamp("us", tz="UTC")),
                    ("temperature_2m_c", pa.float32()),
                    ("precipitation_mm", pa.float32()),
                    ("wind_speed_10m_kmh", pa.float32()),
                    ("fetched_at_utc", pa.timestamp("us", tz="UTC")),
                ]
            )
            table = pa.Table.from_pylist(rows, schema=schema)

            # Parquet nhỏ: chỉ 24 dòng cho 1 ngày
            pq.write_table(table, stage / "hours.parquet", compression="snappy")
            (stage / "raw.json").write_text(json.dumps(payload, ensure_ascii=False) + "\n")
            (stage / "manifest.json").write_text(
                json.dumps(
                    {
                        "source_url": url,
                        "source_sha256": source_sha,
                        "fetched_at_utc": fetched.fetched_at_utc.isoformat(),
                        "latency_ms": fetched.latency_ms,
                        "date": requested_day.isoformat(),
                        "timezone": "UTC",
                        "rows": len(rows),
                        "units": {
                            "temperature_2m_c": "°C",
                            "precipitation_mm": "mm",
                            "wind_speed_10m_kmh": "km/h",
                        },
                    },
                    ensure_ascii=False,
                    indent=2,
                )
                + "\n"
            )

            # Không bao giờ ghi đè version cũ
            os.replace(stage, final)
        finally:
            shutil.rmtree(stage, ignore_errors=True)

        status = "WRITTEN"

    pointer_tmp = day_dir / f".current-{uuid.uuid4().hex}.json"
    pointer_tmp.write_text(json.dumps({"version": version, "source_sha256": source_sha}) + "\n")
    os.replace(pointer_tmp, day_dir / "current.json")

    print(
        json.dumps(
            {
                "status": status,
                "date": requested_day.isoformat(),
                "rows": len(rows),
                "version": version,
                "output": str(final),
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
