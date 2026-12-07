import argparse
import fcntl
import hashlib
import json
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Iterator

import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from urban_mobility.lake.spark import build_spark

# bronze.py nằm ở:
# project/src/urban_mobility/lake/bronze.py
#
# parents[3] chính là project root
PROJECT_ROOT = Path(__file__).resolve().parents[3]

RAW_ROOT = PROJECT_ROOT / "data" / "raw"
AUDIT_ROOT = PROJECT_ROOT / "data" / "tmp" / "week5" / "audit"
LOCK_PATH = PROJECT_ROOT / "data" / "checkpoints" / "bronze.lock"

TRIPS_TABLE = "local.bronze.trips"
STATUS_TABLE = "local.bronze.station_status"
WEATHER_TABLE = "local.bronze.weather_hourly"

TRIP_RAW_COLUMNS = (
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


def read_json(path: Path) -> dict:
    """Đọc JSON và báo đúng file khi bị lỗi"""

    if not path.exists():
        raise FileNotFoundError(f"Không tìm thấy: {path}")

    return json.loads(path.read_text())


def sha256_file(path: Path) -> str:
    """
    Tính SHA-256 theo block 1 MB

    Không đọc cả file vào RAM
    """

    digest = hashlib.sha256()

    with path.open("rb") as file:
        for block in iter(
            lambda: file.read(1024 * 1024),
            b"",
        ):
            digest.update(block)

    return digest.hexdigest()


def relative_path(path: Path) -> str:
    """
    Lưu path tương đối trong lineage

    Không lưu /Users/<username>/... vào bảng
    """

    return path.resolve().relative_to(PROJECT_ROOT.resolve()).as_posix()


@contextmanager
def bronze_write_lock() -> Iterator[None]:
    """
    Chỉ cho phép một Bronze writer chạy tại một thời điểm

    fcntl.flock hoạt động trên macOS/Linux
    LOCK_NB làm tiến trình thứ hai báo lỗi ngay thay vì chờ âm thầm
    """

    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)

    with LOCK_PATH.open("a+") as lock_file:
        try:
            fcntl.flock(
                lock_file.fileno(),
                fcntl.LOCK_EX | fcntl.LOCK_NB,
            )
        except BlockingIOError as error:
            raise RuntimeError("Một Bronze job khác đang giữ lock") from error

        lock_file.seek(0)
        lock_file.truncate()
        lock_file.write(
            json.dumps(
                {
                    "pid": __import__("os").getpid(),
                    "locked_at_utc": datetime.now(UTC).isoformat(),
                }
            )
        )
        lock_file.flush()

        try:
            yield
        finally:
            fcntl.flock(
                lock_file.fileno(),
                fcntl.LOCK_UN,
            )


def create_tables(spark: SparkSession) -> None:
    """
    Tạo namespace và ba Iceberg tables bằng Spark SQL

    TBLPROPERTIES:
        format-version=2:
            Cho phép dùng các tính năng Iceberg hiện đại

        write.target-file-size-bytes=64 MB:
            Phù hợp dữ liệu nhỏ và máy 8 GB

        zstd:
            Nén tốt hơn Snappy cho dữ liệu lưu lâu dài
    """

    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.bronze")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS local.bronze.trips (
            ride_id STRING,
            rideable_type STRING,
            started_at STRING,
            ended_at STRING,
            start_station_name STRING,
            start_station_id STRING,
            end_station_name STRING,
            end_station_id STRING,
            start_lat STRING,
            start_lng STRING,
            end_lat STRING,
            end_lng STRING,
            member_casual STRING,
            started_at_local TIMESTAMP_NTZ,
            ended_at_local TIMESTAMP_NTZ,

            _source_month STRING,
            _source_version STRING,
            _source_file STRING,
            _source_checksum STRING,
            _source_manifest STRING,
            _run_id STRING,
            _ingested_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (_source_month)
        TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.compression-codec' = 'zstd',
            'write.target-file-size-bytes' = '67108864'
        )
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS
        local.bronze.station_status (
            dedupe_key STRING,
            station_id STRING,
            status_hash STRING,
            fetched_at_utc TIMESTAMP,
            feed_last_updated_epoch BIGINT,
            last_reported_epoch BIGINT,
            num_bikes_available BIGINT,
            num_docks_available BIGINT,
            is_renting BOOLEAN,
            is_returning BOOLEAN,
            capacity BIGINT,
            capacity_gap BIGINT,
            station_age_seconds BIGINT,
            station_late BOOLEAN,

            _source_date DATE,
            _source_version STRING,
            _source_file STRING,
            _source_checksum STRING,
            _source_manifest STRING,
            _run_id STRING,
            _ingested_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (_source_date)
        TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.compression-codec' = 'zstd',
            'write.target-file-size-bytes' = '67108864'
        )
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS
        local.bronze.weather_hourly (
            hour_utc TIMESTAMP,
            temperature_2m_c FLOAT,
            precipitation_mm FLOAT,
            wind_speed_10m_kmh FLOAT,
            fetched_at_utc TIMESTAMP,

            _source_date DATE,
            _source_version STRING,
            _source_file STRING,
            _source_checksum STRING,
            _source_manifest STRING,
            _run_id STRING,
            _ingested_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (_source_date)
        TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.compression-codec' = 'zstd',
            'write.target-file-size-bytes' = '67108864'
        )
        """
    )


def already_ingested(
    spark: SparkSession,
    table_name: str,
    source_version: str,
    source_file: str,
) -> bool:
    """
    Idempotency được kiểm tra theo source version + source file

    Ví dụ trip source có hai Parquet parts:
        version A + part-00000
        version A + part-00001

    Nếu job hỏng sau part đầu, rerun chỉ ghi part còn thiếu
    """

    found = (
        spark.table(table_name)
        .where(
            (F.col("_source_version") == source_version) & (F.col("_source_file") == source_file)
        )
        .limit(1)
        .count()
    )

    return found > 0


def add_lineage(
    frame: DataFrame,
    *,
    source_version: str,
    source_file: str,
    source_checksum: str,
    source_manifest: str,
    run_id: str,
    ingested_at: datetime,
) -> DataFrame:
    """Thêm các cột lineage dùng chung cho cả ba bảng"""

    return (
        frame.withColumn(
            "_source_version",
            F.lit(source_version),
        )
        .withColumn(
            "_source_file",
            F.lit(source_file),
        )
        .withColumn(
            "_source_checksum",
            F.lit(source_checksum),
        )
        .withColumn(
            "_source_manifest",
            F.lit(source_manifest),
        )
        .withColumn(
            "_run_id",
            F.lit(run_id),
        )
        .withColumn(
            "_ingested_at",
            F.to_timestamp(F.lit(ingested_at.isoformat())),
        )
    )


def snapshot_count(
    spark: SparkSession,
    table_name: str,
) -> int:
    """Đếm số Iceberg snapshots của table"""

    return spark.table(f"{table_name}.snapshots").count()


def ingest_trips(
    spark: SparkSession,
    month: str,
    run_id: str,
    ingested_at: datetime,
) -> dict:
    """
    Đọc từng Parquet part riêng biệt

    Không gom cả tháng thành pandas DataFrame
    Spark tự stream các row groups từ Parquet
    """

    month_dir = RAW_ROOT / "trips" / f"month={month}"

    pointer_path = month_dir / "current.json"
    pointer = read_json(pointer_path)

    version_dir = month_dir / pointer["version"]
    manifest_path = version_dir / "manifest.json"
    manifest = read_json(manifest_path)

    source_version = pointer["source_sha256"]

    if manifest["source_sha256"] != source_version:
        raise ValueError("Trip current.json không khớp manifest")

    files_audit = []
    appended_files = 0
    skipped_files = 0

    # Manifest tuần 3 có hai parts
    # Mỗi part tạo một Iceberg commit riêng
    for part in manifest["parts"]:
        source_path = version_dir / part["file"]
        source_file = relative_path(source_path)

        actual_checksum = sha256_file(source_path)

        if actual_checksum != part["sha256"]:
            raise ValueError(f"Checksum sai: {source_file}")

        parquet_rows = pq.ParquetFile(source_path).metadata.num_rows

        if parquet_rows != part["rows"]:
            raise ValueError(f"Row count sai: {source_file}: {parquet_rows} != {part['rows']}")

        if already_ingested(
            spark,
            TRIPS_TABLE,
            source_version,
            source_file,
        ):
            skipped_files += 1
            file_status = "SKIPPED"
        else:
            raw = spark.read.parquet(str(source_path.resolve()))

            # Bronze giữ nguyên 13 raw columns dạng string
            # Hai timestamp parse từ tuần 3 vẫn được giữ thêm
            selected = raw.select(
                *[F.col(column).cast("string").alias(column) for column in TRIP_RAW_COLUMNS],
                F.col("started_at_local").cast("timestamp_ntz").alias("started_at_local"),
                F.col("ended_at_local").cast("timestamp_ntz").alias("ended_at_local"),
            )

            selected = selected.withColumn(
                "_source_month",
                F.lit(month),
            )

            selected = add_lineage(
                selected,
                source_version=source_version,
                source_file=source_file,
                source_checksum=actual_checksum,
                source_manifest=relative_path(manifest_path),
                run_id=run_id,
                ingested_at=ingested_at,
            )

            # DataFrameWriterV2 append theo tên cột
            selected.writeTo(TRIPS_TABLE).append()

            appended_files += 1
            file_status = "APPENDED"

        files_audit.append(
            {
                "source_file": source_file,
                "source_checksum": actual_checksum,
                "expected_rows": part["rows"],
                "status": file_status,
            }
        )

    bronze_rows = spark.table(TRIPS_TABLE).where(F.col("_source_version") == source_version).count()

    if bronze_rows != manifest["row_count"]:
        raise ValueError(
            f"Trip Bronze count không khớp manifest: {bronze_rows} != {manifest['row_count']}"
        )

    return {
        "source": "trips",
        "source_version": source_version,
        "expected_rows": manifest["row_count"],
        "bronze_rows": bronze_rows,
        "appended_files": appended_files,
        "skipped_files": skipped_files,
        "files": files_audit,
        "iceberg_snapshots": snapshot_count(
            spark,
            TRIPS_TABLE,
        ),
    }


def count_jsonl_rows(path: Path) -> int:
    """Đếm JSONL theo dòng mà không giữ toàn bộ file trong RAM"""

    with path.open() as file:
        return sum(1 for line in file if line.strip())


def ingest_gbfs(
    spark: SparkSession,
    source_date: str,
    run_id: str,
    ingested_at: datetime,
) -> dict:
    """
    Mỗi station status snapshot là một source version

    status.jsonl tuần 4 đã được dedupe theo:
        station_id + last_reported + status hash
    """

    date_dir = RAW_ROOT / "gbfs" / "station_status" / f"date={source_date}"

    manifest_paths = sorted(date_dir.glob("snapshot=*/manifest.json"))

    if not manifest_paths:
        raise FileNotFoundError(f"Không có GBFS snapshot cho {source_date}")

    expected_total = 0
    appended_files = 0
    skipped_files = 0
    empty_files = 0
    files_audit = []

    for manifest_path in manifest_paths:
        manifest = read_json(manifest_path)
        source_path = manifest_path.parent / "status.jsonl"

        source_version = manifest["snapshot_id"]
        source_file = relative_path(source_path)
        source_checksum = sha256_file(source_path)
        actual_rows = count_jsonl_rows(source_path)
        expected_rows = manifest["new_rows"]

        if actual_rows != expected_rows:
            raise ValueError(
                f"GBFS JSONL count sai: {source_file}: {actual_rows} != {expected_rows}"
            )

        expected_total += expected_rows

        # Empty snapshot không có record để append
        if expected_rows == 0:
            empty_files += 1
            file_status = "EMPTY"
        elif already_ingested(
            spark,
            STATUS_TABLE,
            source_version,
            source_file,
        ):
            skipped_files += 1
            file_status = "SKIPPED"
        else:
            raw = spark.read.json(str(source_path.resolve()))

            selected = raw.select(
                F.col("dedupe_key").cast("string").alias("dedupe_key"),
                F.col("station_id").cast("string").alias("station_id"),
                F.col("status_hash").cast("string").alias("status_hash"),
                F.to_timestamp("fetched_at_utc").alias("fetched_at_utc"),
                F.col("feed_last_updated_epoch").cast("long").alias("feed_last_updated_epoch"),
                F.col("last_reported_epoch").cast("long").alias("last_reported_epoch"),
                F.col("num_bikes_available").cast("long").alias("num_bikes_available"),
                F.col("num_docks_available").cast("long").alias("num_docks_available"),
                F.col("is_renting").cast("boolean").alias("is_renting"),
                F.col("is_returning").cast("boolean").alias("is_returning"),
                F.col("capacity").cast("long").alias("capacity"),
                F.col("capacity_gap").cast("long").alias("capacity_gap"),
                F.col("station_age_seconds").cast("long").alias("station_age_seconds"),
                F.col("station_late").cast("boolean").alias("station_late"),
            )

            selected = selected.withColumn(
                "_source_date",
                F.lit(source_date).cast("date"),
            )

            selected = add_lineage(
                selected,
                source_version=source_version,
                source_file=source_file,
                source_checksum=source_checksum,
                source_manifest=relative_path(manifest_path),
                run_id=run_id,
                ingested_at=ingested_at,
            )

            selected.writeTo(STATUS_TABLE).append()

            appended_files += 1
            file_status = "APPENDED"

        files_audit.append(
            {
                "source_file": source_file,
                "source_version": source_version,
                "source_checksum": source_checksum,
                "expected_rows": expected_rows,
                "status": file_status,
            }
        )

    bronze_rows = (
        spark.table(STATUS_TABLE)
        .where(F.col("_source_date") == F.lit(source_date).cast("date"))
        .count()
    )

    if bronze_rows != expected_total:
        raise ValueError(
            f"GBFS Bronze count không khớp manifests: {bronze_rows} != {expected_total}"
        )

    return {
        "source": "gbfs",
        "source_date": source_date,
        "expected_rows": expected_total,
        "bronze_rows": bronze_rows,
        "appended_files": appended_files,
        "skipped_files": skipped_files,
        "empty_files": empty_files,
        "files": files_audit,
        "iceberg_snapshots": snapshot_count(
            spark,
            STATUS_TABLE,
        ),
    }


def ingest_weather(
    spark: SparkSession,
    source_date: str,
    run_id: str,
    ingested_at: datetime,
) -> dict:
    """Append một weather day version vào Bronze"""

    day_dir = RAW_ROOT / "weather" / f"date={source_date}"

    pointer = read_json(day_dir / "current.json")

    version_dir = day_dir / pointer["version"]
    manifest_path = version_dir / "manifest.json"
    manifest = read_json(manifest_path)
    source_path = version_dir / "hours.parquet"

    source_version = pointer["source_sha256"]

    if manifest["source_sha256"] != source_version:
        raise ValueError("Weather current.json không khớp manifest")

    source_file = relative_path(source_path)
    source_checksum = sha256_file(source_path)

    parquet_rows = pq.ParquetFile(source_path).metadata.num_rows

    if parquet_rows != manifest["rows"]:
        raise ValueError("Weather Parquet count không khớp manifest")

    if already_ingested(
        spark,
        WEATHER_TABLE,
        source_version,
        source_file,
    ):
        appended_files = 0
        skipped_files = 1
        file_status = "SKIPPED"
    else:
        raw = spark.read.parquet(str(source_path.resolve()))

        selected = raw.select(
            F.col("hour_utc").cast("timestamp").alias("hour_utc"),
            F.col("temperature_2m_c").cast("float").alias("temperature_2m_c"),
            F.col("precipitation_mm").cast("float").alias("precipitation_mm"),
            F.col("wind_speed_10m_kmh").cast("float").alias("wind_speed_10m_kmh"),
            F.col("fetched_at_utc").cast("timestamp").alias("fetched_at_utc"),
        )

        selected = selected.withColumn(
            "_source_date",
            F.lit(source_date).cast("date"),
        )

        selected = add_lineage(
            selected,
            source_version=source_version,
            source_file=source_file,
            source_checksum=source_checksum,
            source_manifest=relative_path(manifest_path),
            run_id=run_id,
            ingested_at=ingested_at,
        )

        selected.writeTo(WEATHER_TABLE).append()

        appended_files = 1
        skipped_files = 0
        file_status = "APPENDED"

    bronze_rows = (
        spark.table(WEATHER_TABLE).where(F.col("_source_version") == source_version).count()
    )

    if bronze_rows != manifest["rows"]:
        raise ValueError(
            f"Weather Bronze count không khớp manifest: {bronze_rows} != {manifest['rows']}"
        )

    return {
        "source": "weather",
        "source_date": source_date,
        "source_version": source_version,
        "expected_rows": manifest["rows"],
        "bronze_rows": bronze_rows,
        "appended_files": appended_files,
        "skipped_files": skipped_files,
        "files": [
            {
                "source_file": source_file,
                "source_checksum": source_checksum,
                "expected_rows": manifest["rows"],
                "status": file_status,
            }
        ],
        "iceberg_snapshots": snapshot_count(
            spark,
            WEATHER_TABLE,
        ),
    }


def print_dry_run(
    source: str,
    month: str | None,
    source_date: str | None,
) -> None:
    """
    Dry-run chỉ đọc filesystem

    Không mở JVM
    Không tải Iceberg JAR
    Không ghi warehouse
    """

    if source == "trips":
        month_dir = RAW_ROOT / "trips" / f"month={month}"
        pointer = read_json(month_dir / "current.json")
        manifest = read_json(month_dir / pointer["version"] / "manifest.json")

        result = {
            "mode": "DRY_RUN",
            "source": source,
            "month": month,
            "source_version": pointer["source_sha256"],
            "source_files": len(manifest["parts"]),
            "expected_rows": manifest["row_count"],
            "target_table": TRIPS_TABLE,
        }

    elif source == "gbfs":
        paths = sorted(
            (RAW_ROOT / "gbfs" / "station_status" / f"date={source_date}").glob(
                "snapshot=*/manifest.json"
            )
        )

        expected = sum(read_json(path)["new_rows"] for path in paths)

        result = {
            "mode": "DRY_RUN",
            "source": source,
            "date": source_date,
            "source_files": len(paths),
            "expected_rows": expected,
            "target_table": STATUS_TABLE,
        }

    else:
        day_dir = RAW_ROOT / "weather" / f"date={source_date}"
        pointer = read_json(day_dir / "current.json")
        manifest = read_json(day_dir / pointer["version"] / "manifest.json")

        result = {
            "mode": "DRY_RUN",
            "source": source,
            "date": source_date,
            "source_version": pointer["source_sha256"],
            "source_files": 1,
            "expected_rows": manifest["rows"],
            "target_table": WEATHER_TABLE,
        }

    print(
        json.dumps(
            result,
            ensure_ascii=False,
            indent=2,
        )
    )


def write_audit(
    run_id: str,
    result: dict,
) -> Path:
    """Lưu bằng chứng chạy nhưng không commit dữ liệu lớn"""

    AUDIT_ROOT.mkdir(
        parents=True,
        exist_ok=True,
    )

    path = AUDIT_ROOT / f"{result['source']}-{run_id}.json"

    payload = {
        "run_id": run_id,
        "completed_at_utc": datetime.now(UTC).isoformat(),
        **result,
    }

    path.write_text(
        json.dumps(
            payload,
            ensure_ascii=False,
            indent=2,
            default=str,
        )
        + "\n"
    )

    return path


def main() -> None:
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--source",
        required=True,
        choices=("trips", "gbfs", "weather"),
    )
    parser.add_argument(
        "--month",
        help="Dùng cho trips, dạng YYYY-MM",
    )
    parser.add_argument(
        "--date",
        help="Dùng cho gbfs/weather, dạng YYYY-MM-DD",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
    )

    args = parser.parse_args()

    if args.source == "trips" and not args.month:
        parser.error("--month bắt buộc khi source=trips")

    if (
        args.source
        in {
            "gbfs",
            "weather",
        }
        and not args.date
    ):
        parser.error("--date bắt buộc khi source=gbfs/weather")

    if args.dry_run:
        print_dry_run(
            args.source,
            args.month,
            args.date,
        )
        return

    run_id = uuid.uuid4().hex
    ingested_at = datetime.now(UTC)

    # Lock được lấy trước khi Spark session được mở
    with bronze_write_lock():
        spark = build_spark(PROJECT_ROOT)

        try:
            create_tables(spark)

            if args.source == "trips":
                result = ingest_trips(
                    spark,
                    args.month,
                    run_id,
                    ingested_at,
                )
            elif args.source == "gbfs":
                result = ingest_gbfs(
                    spark,
                    args.date,
                    run_id,
                    ingested_at,
                )
            else:
                result = ingest_weather(
                    spark,
                    args.date,
                    run_id,
                    ingested_at,
                )

            audit_path = write_audit(
                run_id,
                result,
            )

            print(
                json.dumps(
                    {
                        "status": "COMPLETE",
                        "run_id": run_id,
                        "audit": relative_path(audit_path),
                        **result,
                    },
                    ensure_ascii=False,
                    indent=2,
                    default=str,
                )
            )

        finally:
            # Luôn tắt JVM kể cả khi validation hoặc append lỗi
            spark.stop()


if __name__ == "__main__":
    main()
