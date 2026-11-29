import argparse
import csv
import io
import json
import zipfile
from collections import Counter
from pathlib import Path


REQUIRED_COLUMNS = {
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_id",
    "end_station_id",
    "member_casual"
}

OUTPUT_DIR = Path("reports/week1")


def profile_zip(zip_path: Path, max_rows: int) -> dict:
    null_counts = Counter()
    pickup_counts = Counter()
    station_names = {}
    member_counts = Counter()
    seen_ride_ids = set()

    rows_scanned = 0
    duplicate_ids_in_first_100k = 0
    started_min = None
    started_max = None
    columns = None
    csv_files = []

    # ZipFile.open đọc từng CSV bên trong ZIP
    # Không giải nén toàn bộ file ra ổ và không giữ cả bảng trong RAM
    with zipfile.ZipFile(zip_path) as archive:
        members = sorted(
            member for member in archive.namelist()
            if member.lower().endswith(".csv")
            and not member.startswith("__MACOSX/")
        )

        if not members:
            raise RuntimeError("ZIP không có file CSV")

        for member in members:
            csv_files.append(member)

            with archive.open(member) as raw_file:
                with io.TextIOWrapper(
                    raw_file, encoding="utf-8-sig", newline=""
                ) as text_file:
                    reader = csv.DictReader(text_file)
                    current_columns = reader.fieldnames or []

                    missing = REQUIRED_COLUMNS - set(current_columns)
                    if missing:
                        raise RuntimeError(f"{member} thiếu cột: {sorted(missing)}")

                    if columns is None:
                        columns = current_columns
                    elif set(columns) != set(current_columns):
                        raise RuntimeError(f"Schema khác giữa các CSV trong ZIP: {member}")

                    for row in reader:
                        rows_scanned += 1

                        for column in columns:
                            if not (row.get(column) or "").strip():
                                null_counts[column] += 1

                        station_id = (row.get("start_station_id") or "").strip()
                        if station_id:
                            pickup_counts[station_id] += 1
                            station_names.setdefault(
                                station_id,
                                (row.get("start_station_name") or "").strip()
                            )

                        member_counts[
                            (row.get("member_casual") or "missing").strip()
                        ] += 1

                        started_at = (row.get("started_at") or "").strip()
                        if started_at:
                            started_min = min(started_min or started_at, started_at)
                            started_max = max(started_max or started_at, started_at)

                        # Giới hạn bộ nhớ khi kiểm tra duplicate ride_id
                        if rows_scanned <= 100_000:
                            ride_id = (row.get("ride_id") or "").strip()
                            if ride_id in seen_ride_ids:
                                duplicate_ids_in_first_100k += 1
                            seen_ride_ids.add(ride_id)

                        if max_rows and rows_scanned >= max_rows:
                            break

            if max_rows and rows_scanned >= max_rows:
                break

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Lưu count theo trạm để có thể kiểm tra bằng SQL
    with (OUTPUT_DIR / "station_pickups.csv").open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.writer(file)
        writer.writerow(["station_id", "station_name", "pickups"])
        for station_id, count in pickup_counts.most_common():
            writer.writerow(
                [
                    station_id,
                    station_names.get(station_id, ""),
                    count
                ]
            )

    with (OUTPUT_DIR / "selected_stations.csv").open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.writer(file)
        writer.writerow(["station_id", "station_name", "pickups"])
        for station_id, count in pickup_counts.most_common(50):
            writer.writerow(
                [station_id, station_names.get(station_id, ""), count]
            )

    return {
        "source_file": str(zip_path),
        "csv_files_read": csv_files,
        "columns": columns,
        "rows_scanned": rows_scanned,
        "is_sample": max_rows > 0,
        "null_counts": dict(null_counts),
        "member_counts": dict(member_counts),
        "distinct_start_stations": len(pickup_counts),
        "duplicate_ride_ids_first_100k": duplicate_ids_in_first_100k,
        "started_at_min_source_text": started_min,
        "started_at_max_source_text": started_max,
        "timezone_note": (
            "Trip timestamps chưa có timezone trong profile; "
            "giả định America/New_York sẽ được kiểm tra khi transform"
        )
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument(
        "--max-rows",
        type=int,
        default=100_000,
        help="0 = đọc toàn bộ tháng; mặc định đọc 100k dòng cho smoke test"
    )
    args = parser.parse_args()

    if not args.input.is_file():
        parser.error(f"Không thấy ZIP: {args.input}")
    if args.max_rows < 0:
        parser.error("--max-rows phải >= 0")

    result = profile_zip(args.input, args.max_rows)

    output = OUTPUT_DIR / "trip_profile.json"
    output.write_text(
        json.dumps(result, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )

    print(f"Rows scanned: {result['rows_scanned']:,}")
    print(f"CSV files read: {len(result['csv_files_read'])}")
    print(f"Start stations: {result['distinct_start_stations']:,}")
    print(f"Sample only: {result['is_sample']}")
    print(f"Saved: {output}")
    print(f"Saved: {OUTPUT_DIR / 'selected_stations.csv'}")


if __name__ == "__main__":
    main()
