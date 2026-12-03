import argparse
import hashlib
import json
import os
import shutil
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel, Field

from urban_mobility.contracts import StationStatus
from urban_mobility.ingest.fetch_json import FetchResult, fetch_json

DISCOVERY_URL = "https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json"
RAW_ROOT = Path("data/raw/gbfs")


class StationInfo(BaseModel):
    # extra=ignore là mặc định của Pydantic
    # Các trường mới từ GBFS vẫn còn nguyên trong raw.json
    station_id: str
    name: str
    short_name: str | None = None
    lat: float
    lon: float
    capacity: int | None = Field(default=None, ge=0)


def canonical_hash(value: Any) -> str:
    # Cùng nội dung JSON sẽ cho cùng SHA-256 dù thứ tự key đổi
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
    return hashlib.sha256(encoded).hexdigest()


def feed_urls(discover: dict) -> dict[str, str]:
    # Tìm URL hiện hành từ discovery, không hardcode status URL
    for language_data in discover["data"].values():
        feeds = language_data.get("feeds", [])
        urls = {item["name"]: item["url"] for item in feeds}

        if "station_information" in urls and "station_status" in urls:
            return urls

    raise ValueError("Discovery thiếu station_information/station_status")


def save_information(url: str, day_utc: str) -> dict[str, StationInfo]:
    # Lấy metadata trạm 1 lần mỗi ngày UTC
    final = RAW_ROOT / "station_information" / f"date={day_utc}"
    raw_path = final / "raw.json"

    if raw_path.exists():
        # Chạy lại trong cùng ngày thì dùng metadata đã lưu
        payload = json.loads(raw_path.read_text())
        print(f"Station information cached: {raw_path}", flush=True)
    else:
        fetched = fetch_json(url)
        payload = fetched.payload
        stations = payload["data"]["stations"]

        # Validate trước khi tạo output chính thức
        models = [StationInfo.model_validate(row) for row in stations]

        # Stage cùng ổ đĩa để đổi tên nguyên thư mục sau khi ghi đủ
        final.parent.mkdir(parents=True, exist_ok=True)
        stage = final.parent / f".stage-{uuid.uuid4().hex}"
        stage.mkdir()

        try:
            (stage / "raw.json").write_text(json.dumps(payload, ensure_ascii=False) + "\n")

            inventory_schema = pa.schema(
                [
                    ("station_id", pa.string()),
                    ("name", pa.string()),
                    ("short_name", pa.string()),
                    ("lat", pa.float64()),
                    ("lon", pa.float64()),
                    ("capacity", pa.int64()),
                ]
            )
            table = pa.Table.from_pylist(
                [model.model_dump() for model in models], schema=inventory_schema
            )
            pq.write_table(table, stage / "inventory.parquet", compression="snappy")

            (stage / "manifest.json").write_text(
                json.dumps(
                    {
                        "source_url": url,
                        "fetched_at_utc": fetched.fetched_at_utc.isoformat(),
                        "last_updated_epoch": payload["last_updated"],
                        "ttl_seconds": payload["ttl"],
                        "latency_ms": fetched.latency_ms,
                        "station_count": len(models),
                    },
                    indent=2,
                )
                + "\n"
            )

            # Nếu đang mất mạng hoặc validate lỗi thì chưa tới dòng này
            os.replace(stage, final)
        finally:
            shutil.rmtree(stage, ignore_errors=True)

        print(f"Station inventory: {len(models)} stations", flush=True)

    models = [StationInfo.model_validate(row) for row in payload["data"]["stations"]]

    return {model.station_id: model for model in models}


def load_seen_keys(day_utc: str) -> set[str]:
    # Đọc key đã publish trong ngày để rerun không nhân đôi
    day_dir = RAW_ROOT / "station_status" / f"date={day_utc}"
    seen: set[str] = set()

    # Phiên 15 phút chỉ có ít file, đọc key này nhẹ
    for path in day_dir.glob("snapshot=*/status.jsonl"):
        with path.open() as file:
            for line in file:
                seen.add(json.loads(line)["dedupe_key"])

    return seen


def save_status(
    fetched: FetchResult,
    url: str,
    info: dict[str, StationInfo],
    seen: set[str],
    previous_last_updated: int | None,
) -> dict:
    # Lưu 1 snapshot raw và các dòng status chưa xuất hiện
    payload = fetched.payload
    last_updated = int(payload["last_updated"])
    ttl = int(payload["ttl"])
    stations = payload["data"]["stations"]

    if ttl < 0 or not isinstance(stations, list):
        raise ValueError("GBFS status thiếu ttl hoặc stations hợp lệ")

    day_utc = fetched.fetched_at_utc.date().isoformat()
    day_dir = RAW_ROOT / "station_status" / f"date={day_utc}"

    # 2 lần tải đúng cùng feed sẽ có cùng tên snapshot
    snapshot_id = f"{last_updated}-{canonical_hash(payload)[:12]}"
    final = day_dir / f"snapshot={snapshot_id}"

    feed_age = round(fetched.fetched_at_utc.timestamp() - last_updated)
    feed_late = feed_age > max(300, ttl * 2)

    if final.exists():
        return {
            "status": "SKIPPED",
            "snapshot": str(final),
            "ttl_seconds": ttl,
            "feed_age_seconds": feed_age,
            "feed_late": feed_late,
        }

    new_keys: set[str] = set()
    rows: list[dict] = []
    duplicate_rows = 0
    station_late_rows = 0
    capacity_gap_rows = 0

    for raw in stations:
        # Contract bắt các trường status cốt lõi và số âm
        station = StationStatus.model_validate(raw)

        # Hash cả record, không chỉ bikes/docks
        status_hash = canonical_hash(raw)
        dedupe_key = canonical_hash([station.station_id, station.last_reported, status_hash])

        if dedupe_key in seen or dedupe_key in new_keys:
            duplicate_rows += 1
            continue

        new_keys.add(dedupe_key)

        station_age = round(fetched.fetched_at_utc.timestamp() - station.last_reported)
        station_late = station_age > 300
        station_late_rows += int(station_late)

        capacity = info[station.station_id].capacity if station.station_id in info else None
        capacity_gap = (
            station.num_bikes_available + station.num_docks_available - capacity
            if capacity is not None
            else None
        )
        capacity_gap_rows += int(capacity_gap is not None and capacity_gap != 0)

        rows.append(
            {
                "dedupe_key": dedupe_key,
                "station_id": station.station_id,
                "status_hash": status_hash,
                "fetched_at_utc": fetched.fetched_at_utc.isoformat(),
                "feed_last_updated_epoch": last_updated,
                "last_reported_epoch": station.last_reported,
                "num_bikes_available": station.num_bikes_available,
                "num_docks_available": station.num_docks_available,
                "is_renting": station.is_renting,
                "is_returning": station.is_returning,
                "capacity": capacity,
                "capacity_gap": capacity_gap,
                "station_age_seconds": station_age,
                "station_late": station_late,
            }
        )

    manifest = {
        "source_url": url,
        "snapshot_id": snapshot_id,
        "fetched_at_utc": fetched.fetched_at_utc.isoformat(),
        "last_updated_epoch": last_updated,
        "ttl_seconds": ttl,
        "latency_ms": fetched.latency_ms,
        "feed_age_seconds": feed_age,
        "feed_late": feed_late,
        "feed_unchanged": previous_last_updated == last_updated,
        "source_rows": len(stations),
        "new_rows": len(rows),
        "duplicate_rows": duplicate_rows,
        "station_late_rows": station_late_rows,
        "capacity_gap_rows": capacity_gap_rows,
    }

    day_dir.mkdir(parents=True, exist_ok=True)
    stage = day_dir / f".stage-{uuid.uuid4().hex}"
    stage.mkdir()

    try:
        # Raw giữ đủ mọi station, kể cả station không thuộc cohort 50 trạm
        (stage / "raw.json").write_text(json.dumps(payload, ensure_ascii=False) + "\n")

        with (stage / "status.jsonl").open("w") as file:
            for row in rows:
                file.write(json.dumps(row, ensure_ascii=False) + "\n")

        (stage / "manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n"
        )

        # Chỉ publish khi cả ba file đã ghi xong
        os.replace(stage, final)
    finally:
        shutil.rmtree(stage, ignore_errors=True)

    # Chỉ cập nhật bộ nhớ sau khi publish thành công
    seen.update(new_keys)

    return {
        "status": "WRITTEN",
        "snapshot": str(final),
        "ttl_seconds": ttl,
        "new_rows": len(rows),
        "duplicate_rows": duplicate_rows,
        "feed_age_seconds": feed_age,
        "feed_late": feed_late,
        "station_late_rows": station_late_rows,
        "capacity_gap_rows": capacity_gap_rows,
    }


def append_poll_log(record: dict) -> None:
    # Log 1 dòng cho mỗi lần poll, kể cả lần lỗi hoặc bị skip
    path = RAW_ROOT / "poll_log.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("a") as file:
        file.write(json.dumps(record, ensure_ascii=False) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=float, default=15)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--discovery-url", default=DISCOVERY_URL)
    args = parser.parse_args()

    if args.minutes <= 0:
        parser.error("--minutes phải > 0")

    # 1. Chỉ discovery URL là cố định
    discovery = fetch_json(args.discovery_url)
    urls = feed_urls(discovery.payload)

    # 2. Metadata trạm lấy một lần cho ngày UTC hiện tại
    day_utc = datetime.now(UTC).date().isoformat()
    info = save_information(urls["station_information"], day_utc)

    # 3. Tải key đã publish trước đó để rerun không nhân đôi
    seen_day = day_utc
    seen = load_seen_keys(seen_day)

    deadline = time.monotonic() + args.minutes * 60
    previous_last_updated = None
    ttl = 60

    while True:
        try:
            fetched = fetch_json(urls["station_status"])
            current_day = fetched.fetched_at_utc.date().isoformat()

            # Nếu poll đi qua nửa đêm UTC, chuyển sang partition ngày mới
            if current_day != seen_day:
                seen_day = current_day
                seen = load_seen_keys(seen_day)

            result = save_status(
                fetched,
                urls["station_status"],
                info,
                seen,
                previous_last_updated,
            )
            previous_last_updated = int(fetched.payload["last_updated"])
            ttl = max(1, int(result["ttl_seconds"]))

        except Exception as error:
            # Một poll lỗi không sửa hay xóa snapshot đã publish
            result = {
                "status": "ERROR",
                "at_utc": datetime.now(UTC).isoformat(),
                "error": str(error),
                "ttl_seconds": ttl,
            }

        append_poll_log(result)
        print(json.dumps(result, ensure_ascii=False), flush=True)

        if args.once or time.monotonic() >= deadline:
            break

        # Không poll dày hơn TTL; cũng không ngủ vượt thời hạn 15 phút
        remaining = deadline - time.monotonic()
        time.sleep(min(ttl, max(0, remaining)))


if __name__ == "__main__":
    main()
