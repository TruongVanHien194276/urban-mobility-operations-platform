import argparse
import csv
import hashlib
import io
import json
import os
import re
import shutil
import sqlite3
import time
import uuid
import zipfile
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from urban_mobility.config import Settings

# 13 cột trong CSV tuần 1
RAW_COLUMNS = (
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_name",
    "start_station_id",
    "end_station_name",
    "end_station_id",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "member_casual",
)

# Giữ nguyên mọi cột nguồn dưới dạng text
# 2 cột cuối là kết quả parse, chưa chuyển sang UTC
SCHEMA = pa.schema(
    [pa.field(name, pa.string()) for name in RAW_COLUMNS]
    + [
        pa.field("started_at_local", pa.timestamp("us")),
        pa.field("ended_at_local", pa.timestamp("us")),
    ]
)

# Chỉ giữ tối đa 20000 dòng CSV trong 1 batch
CHUNK_ROWS = 20_000


def sha256_file(path: Path) -> str:
    # Đọc từng 1 MB để tính hash, không nạp cả file vào RAM
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for block in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def valid_zip(path: Path) -> None:
    # testzip đọc và kiểm tra CRC của từng member trong ZIP
    with zipfile.ZipFile(path) as archive:
        bad_member = archive.testzip()
        if bad_member:
            raise zipfile.BadZipFile(f"CRC lỗi: {bad_member}")

        if not any(name.lower().endswith(".csv") for name in archive.namelist()):
            raise ValueError("ZIP không chứa CSV")


def download(url: str, month: str, max_bytes: int) -> tuple[Path, str | None]:
    download_dir = Path("data/tmp/week3/downloads")
    download_dir.mkdir(parents=True, exist_ok=True)

    partial = download_dir / f"{month}.zip.partial"
    etag_file = download_dir / f"{month}.etag"
    complete = download_dir / f"{month}.zip"

    timeout = httpx.Timeout(connect=20, read=60, write=20, pool=20)

    with httpx.Client(
        timeout=timeout,
        follow_redirects=True,
        headers={"User-Agent": "urban-mobility-portfolio/0.1", "Accept-Encoding": "identity"},
    ) as client:
        for attempt in range(1, 5):
            # Nếu lần trước tải dở và có ETag, xin phần bytes còn lại
            old_etag = etag_file.read_text().strip() if etag_file.exists() else None
            offset = partial.stat().st_size if partial.exists() and old_etag else 0
            headers = {"Range": f"bytes={offset}-", "If-Range": old_etag} if offset else {}
            retry_after = 0

            try:
                with client.stream("GET", url, headers=headers) as response:
                    if response.status_code == 416:
                        partial.unlink(missing_ok=True)
                        etag_file.unlink(missing_ok=True)
                        raise RuntimeError("Range không hợp lệ, tải lại từ đầu")

                    # Chỉ retry các lỗi tạm thời hoặc rate limit
                    if response.status_code in (408, 429, 500, 502, 503, 504):
                        value = response.headers.get("Retry-After", "")
                        retry_after = min(int(value), 30) if value.isdigit() else 0
                        raise RuntimeError(f"HTTP {response.status_code}")

                    # Ví dụ 404 thì dừng, không retry vô ích
                    response.raise_for_status()

                    append = response.status_code == 206 and offset > 0

                    if append:
                        expected = f"bytes {offset}-"
                        content_range = response.headers.get("Content-Range", "")

                        if not content_range.startswith(expected):
                            partial.unlink(missing_ok=True)
                            etag_file.unlink(missing_ok=True)
                            raise RuntimeError("Content-Range không khớp, tải lại từ đầu")

                        if response.headers.get("ETag") != old_etag:
                            partial.unlink(missing_ok=True)
                            etag_file.unlink(missing_ok=True)
                            raise RuntimeError("ETag đổi, tải lại từ đầu")

                    etag = response.headers.get("ETag")

                    if not append:
                        # Server trả 200: ghi mới từ byte đầu tiên
                        if etag:
                            etag_file.write_text(etag)
                        else:
                            etag_file.unlink(missing_ok=True)

                    count = offset if append else 0
                    next_report = ((count // (5 * 1024 * 1024)) + 1) * (5 * 1024 * 1024)

                    with partial.open("ab" if append else "wb") as file:
                        for block in response.iter_bytes(chunk_size=1024 * 1024):
                            count += len(block)

                            if count > max_bytes:
                                raise ValueError("ZIP vượt giới hạn MOBILITY_MAX_DOWNLOAD_MB")

                            file.write(block)

                            if count >= next_report:
                                print(f"Downloaded {count / 1024 / 1024:.0f} MiB", flush=True)
                                next_report += 5 * 1024 * 1024

                    print(f"Downloaded {count:,} bytes", flush=True)

                print("Verifying ZIP CRC...", flush=True)
                valid_zip(partial)

                # Chỉ sau khi ZIP hợp lệ mới đổi tên .partial thành .zip
                os.replace(partial, complete)
                return complete, etag

            except zipfile.BadZipFile:
                # ZIP hỏng thì bỏ file dở, retry từ đầu
                partial.unlink(missing_ok=True)
                etag_file.unlink(missing_ok=True)
                if attempt == 4:
                    raise

            except (httpx.TransportError, RuntimeError) as error:
                if attempt == 4:
                    raise
                print(f"Retry {attempt}/4: {error}", flush=True)

            # Không gửi nhiều request liên tiếp khi mạng hoặc nguồn đang lỗi
            time.sleep(max(2**attempt, retry_after))

    raise RuntimeError("Download failed")


def parse_local_time(value: str | None) -> datetime | None:
    # Parse timestamp nguồn nhưng chưa tự đoán timezone
    if not value:
        return None

    try:
        parsed = datetime.fromisoformat(value)
        return parsed if parsed.tzinfo is None else None
    except ValueError:
        return None


def write_batch(rows: list[dict], writer: pq.ParquetWriter, ids: sqlite3.Connection) -> int:
    # SQLite lưu ride_id trên đĩa
    # Nhờ vậy không cần giữ hàng triệu ride_id trong 1 Python set
    nonblank_ids = [(row["ride_id"],) for row in rows if row["ride_id"]]
    before = ids.total_changes

    ids.executemany("INSERT OR IGNORE INTO seen VALUES (?)", nonblank_ids)
    ids.commit()

    duplicates = len(nonblank_ids) - (ids.total_changes - before)

    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    writer.write_table(table, row_group_size=CHUNK_ROWS)

    return duplicates


def convert_archive(zip_path: Path, stage: Path, sqlite_path: Path) -> dict:
    nulls = Counter()
    invalid_times = Counter()
    parts = []
    total_rows = 0
    duplicate_ids = 0

    with sqlite3.connect(sqlite_path) as ids:
        ids.execute("CREATE TABLE seen (ride_id TEXT PRIMARY KEY) WITHOUT ROWID")

        with zipfile.ZipFile(zip_path) as archive:
            members = sorted(
                name
                for name in archive.namelist()
                if name.lower().endswith(".csv") and not name.startswith("__MACOSX/")
            )

            if not members:
                raise ValueError("ZIP không chứa CSV")

            # Mỗi CSV trong ZIP tạo 1 part Parquet
            for number, member in enumerate(members):
                part_path = stage / f"part-{number:05d}.parquet"
                member_rows = 0

                # Nhiều batch sẽ thành nhiều row group trong cùng part
                writer = pq.ParquetWriter(part_path, SCHEMA, compression="snappy")

                try:
                    with archive.open(member) as binary:
                        with io.TextIOWrapper(binary, encoding="utf-8-sig", newline="") as text:
                            reader = csv.DictReader(text)

                            if reader.fieldnames is None or set(reader.fieldnames) != set(
                                RAW_COLUMNS
                            ):
                                raise ValueError(
                                    f"Schema drift trong {member}: {reader.fieldnames}"
                                )

                            batch = []

                            for raw in reader:
                                if None in raw:
                                    raise ValueError(f"CSV dư cột trong {member}")

                                # Đếm null nhưng giữ nguyên giá trị nguồn
                                for name in RAW_COLUMNS:
                                    if raw[name] is None or not raw[name].strip():
                                        nulls[name] += 1

                                row = {name: raw[name] for name in RAW_COLUMNS}

                                for source, parsed in (
                                    ("started_at", "started_at_local"),
                                    ("ended_at", "ended_at_local"),
                                ):
                                    row[parsed] = parse_local_time(raw[source])

                                    if raw[source] and row[parsed] is None:
                                        invalid_times[source] += 1

                                batch.append(row)

                                if len(batch) >= CHUNK_ROWS:
                                    duplicate_ids += write_batch(batch, writer, ids)
                                    member_rows += len(batch)
                                    batch.clear()

                                    if member_rows % 100_000 == 0:
                                        print(f"{member}: {member_rows:,} rows", flush=True)

                            if batch:
                                duplicate_ids += write_batch(batch, writer, ids)
                                member_rows += len(batch)

                finally:
                    writer.close()

                total_rows += member_rows

                parts.append(
                    {
                        "file": part_path.name,
                        "csv_member": member,
                        "rows": member_rows,
                        "sha256": sha256_file(part_path),
                    }
                )

                print(f"{member}: {member_rows:,} rows", flush=True)

    if total_rows == 0:
        raise ValueError("ZIP không có dòng dữ liệu")

    return {
        "row_count": total_rows,
        "duplicate_ride_ids": duplicate_ids,
        "null_counts": dict(nulls),
        "invalid_timestamps": dict(invalid_times),
        "parts": parts,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True, help="YYYY-MM")

    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--execute", action="store_true")

    parser.add_argument(
        "--sample-zip",
        type=Path,
        help="Test offline, ghi vào data/tmp/week3/smoke",
    )

    args = parser.parse_args()

    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", args.month):
        parser.error("--month phải là YYYY-MM")

    settings = Settings.from_env()

    source_url = (
        args.sample_zip.resolve().as_uri()
        if args.sample_zip
        else (
            f"{str(settings.citi_base_url).rstrip('/')}/"
            f"{args.month.replace('-', '')}-citibike-tripdata.zip"
        )
    )

    # Sample luôn ghi vào data/tmp, không giả làm tháng dữ liệu đầy đủ
    root = Path("data/tmp/week3/smoke") if args.sample_zip else settings.raw_dir
    month_dir = root / f"month={args.month}"

    # In kế hoạch trước mọi thao tác ghi file hoặc gọi mạng
    print(
        json.dumps(
            {
                "mode": "EXECUTE" if args.execute else "DRY_RUN",
                "month": args.month,
                "source_url": source_url,
                "output": str(month_dir),
                "max_download_mb": settings.max_download_mb,
            }
        ),
        flush=True,
    )

    if not args.execute:
        return

    if not args.sample_zip and not settings.allow_network:
        parser.error("Đặt MOBILITY_ALLOW_NETWORK=true trước khi tải")

    run_id = uuid.uuid4().hex
    work_dir = Path("data/tmp/week3/work") / run_id
    work_dir.mkdir(parents=True, exist_ok=True)

    try:
        if args.sample_zip:
            zip_path = args.sample_zip
            print("Verifying sample ZIP CRC...", flush=True)
            valid_zip(zip_path)
            etag = None
        else:
            zip_path, etag = download(
                source_url,
                args.month.replace("-", ""),
                settings.max_download_mb * 1024 * 1024,
            )

        source_sha = sha256_file(zip_path)
        month_dir.mkdir(parents=True, exist_ok=True)

        # Cùng bytes → cùng version
        # Bytes nguồn đổi → version mới, không đụng bản cũ
        version = f"version={source_sha[:16]}"
        final = month_dir / version

        if final.exists():
            manifest = json.loads((final / "manifest.json").read_text())

            if manifest["source_sha256"] != source_sha:
                raise RuntimeError("Hash prefix collision")

            status = "SKIPPED"
        else:
            stage = month_dir / f".staging-{run_id}"
            stage.mkdir()

            try:
                print(
                    "Converting CSV to Parquet...",
                    flush=True,
                )
                profile = convert_archive(
                    zip_path,
                    stage,
                    work_dir / "ids.sqlite3",
                )

                manifest = {
                    "run_id": run_id,
                    "month": args.month,
                    "is_sample": bool(args.sample_zip),
                    "source_url": source_url,
                    "etag": etag,
                    "source_sha256": source_sha,
                    "source_size_bytes": zip_path.stat().st_size,
                    "created_at_utc": datetime.now(UTC).isoformat(),
                    **profile,
                }

                (stage / "manifest.json").write_text(
                    json.dumps(
                        manifest,
                        ensure_ascii=False,
                        indent=2,
                    )
                    + "\n"
                )

                # Stage và final ở cùng ổ đĩa: rename nguyên thư mục
                os.replace(stage, final)

            finally:
                shutil.rmtree(stage, ignore_errors=True)

            status = "CREATED"

        # current.json cho biết version mới nhất đã quan sát
        pointer = month_dir / "current.json"
        pointer_tmp = month_dir / f".current-{run_id}.json"

        pointer_tmp.write_text(
            json.dumps(
                {
                    "version": version,
                    "source_sha256": source_sha,
                }
            )
            + "\n"
        )

        os.replace(pointer_tmp, pointer)

        print(
            json.dumps(
                {
                    "status": status,
                    "manifest": str(final / "manifest.json"),
                    "version": version,
                    "rows": manifest["row_count"],
                    "duplicates": manifest["duplicate_ride_ids"],
                }
            ),
            flush=True,
        )

    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
