import argparse
import json
import uuid
from datetime import UTC, datetime

import pyarrow.parquet as pq
from pyspark.sql import functions as F

from urban_mobility.lake.bronze import (
    PROJECT_ROOT,
    already_ingested,
    bronze_write_lock,
    relative_path,
    sha256_file,
)
from urban_mobility.lake.spark import build_spark

TABLE = "local.bronze.station_information"
RAW_ROOT = PROJECT_ROOT / "data" / "raw" / "gbfs" / "station_information"


def create_table(spark) -> None:
    # Station metadata là Bronze append-only, chưa làm SCD2 ở đây
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.bronze")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS local.bronze.station_information (
            station_id STRING,
            name STRING,
            short_name STRING,
            lat DOUBLE,
            lon DOUBLE,
            capacity BIGINT,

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
            'write.parquet.compression-codec' = 'zstd'
        )
        """
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    day_dir = RAW_ROOT / f"date={args.date}"
    parquet_path = day_dir / "inventory.parquet"
    manifest_path = day_dir / "manifest.json"

    if not parquet_path.exists():
        raise FileNotFoundError(f"Không tìm thấy {parquet_path}")

    manifest = json.loads(manifest_path.read_text())
    parquet_rows = pq.ParquetFile(parquet_path).metadata.num_rows
    source_checksum = sha256_file(parquet_path)

    if parquet_rows != manifest["station_count"]:
        raise ValueError(f"Station count không khớp: {parquet_rows} != {manifest['station_count']}")

    plan = {
        "source": relative_path(parquet_path),
        "source_date": args.date,
        "source_version": source_checksum,
        "rows": parquet_rows,
        "target": TABLE,
        "mode": "DRY_RUN" if args.dry_run else "EXECUTE",
    }

    print(json.dumps(plan, indent=2))

    if args.dry_run:
        return

    run_id = uuid.uuid4().hex
    ingested_at = datetime.now(UTC)

    with bronze_write_lock():
        spark = build_spark(PROJECT_ROOT)

        try:
            create_table(spark)

            source_file = relative_path(parquet_path)

            if already_ingested(spark, TABLE, source_checksum, source_file):
                print(
                    json.dumps(
                        {"status": "SKIPPED", "reason": "SOURCE_VERSION_EXISTS", **plan}, indent=2
                    )
                )
                return

            frame = (
                spark.read.parquet(str(parquet_path.resolve()))
                .select(
                    F.trim("station_id").alias("station_id"),
                    F.trim("name").alias("name"),
                    F.trim("short_name").alias("short_name"),
                    F.col("lat").cast("double").alias("lat"),
                    F.col("lon").cast("double").alias("lon"),
                    F.col("capacity").cast("long").alias("capacity"),
                )
                .withColumn("_source_date", F.lit(args.date).cast("date"))
                .withColumn("_source_version", F.lit(source_checksum))
                .withColumn("_source_file", F.lit(source_file))
                .withColumn("_source_checksum", F.lit(source_checksum))
                .withColumn("_source_manifest", F.lit(relative_path(manifest_path)))
                .withColumn("_run_id", F.lit(run_id))
                .withColumn("_ingested_at", F.lit(ingested_at).cast("timestamp"))
            )

            frame.writeTo(TABLE).append()

            bronze_rows = (
                spark.table(TABLE).where(F.col("_source_version") == source_checksum).count()
            )

            if bronze_rows != parquet_rows:
                raise ValueError(f"Station Bronze count sai: {bronze_rows} != {parquet_rows}")

            print(
                json.dumps(
                    {"status": "COMPLETE", "run_id": run_id, "bronze_rows": bronze_rows, **plan},
                    indent=2,
                )
            )

        finally:
            spark.stop()


if __name__ == "__main__":
    main()
