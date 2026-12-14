import argparse
import json
import uuid
from datetime import UTC, datetime
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from urban_mobility.lake.bronze import PROJECT_ROOT, bronze_write_lock, relative_path
from urban_mobility.lake.silver_quality import (
    add_stable_record_key,
    clean_string,
    prepare_status,
    prepare_trips,
    prepare_weather,
    reason_string,
)
from urban_mobility.lake.spark import build_spark

TRIPS = "local.silver.trips"
STATUS = "local.silver.station_status"
WEATHER = "local.silver.weather_hourly"
STATIONS = "local.silver.stations"
QUARANTINE = "local.silver.quarantine"
RECONCILIATION = "local.silver.reconciliation"

AUDIT_ROOT = PROJECT_ROOT / "data" / "tmp" / "week6" / "audit"


def create_tables(spark) -> None:
    """Tạo Silver schema một lần, các lần sau chỉ dùng MERGE"""

    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.silver")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS local.silver.trips (
            ride_id STRING,
            source_version STRING,
            rideable_type STRING,
            member_type STRING,
            start_station_id STRING,
            start_station_name STRING,
            end_station_id STRING,
            end_station_name STRING,
            start_lat DOUBLE,
            start_lng DOUBLE,
            end_lat DOUBLE,
            end_lng DOUBLE,
            started_at_local TIMESTAMP_NTZ,
            ended_at_local TIMESTAMP_NTZ,
            started_at_utc TIMESTAMP,
            ended_at_utc TIMESTAMP,
            started_hour_local TIMESTAMP_NTZ,
            started_hour_utc TIMESTAMP,
            duration_seconds BIGINT,
            service_month STRING,
            start_station_mapping_status STRING,
            end_station_mapping_status STRING,
            source_file STRING,
            bronze_run_id STRING,
            bronze_ingested_at TIMESTAMP,
            silver_run_id STRING,
            silver_processed_at TIMESTAMP,
            is_current BOOLEAN
        )
        USING iceberg
        PARTITIONED BY (service_month)
        TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.compression-codec' = 'zstd',
            'write.target-file-size-bytes' = '67108864'
        )
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS local.silver.station_status (
            dedupe_key STRING,
            station_id STRING,
            fetched_at_utc TIMESTAMP,
            last_reported_utc TIMESTAMP,
            num_bikes_available BIGINT,
            num_docks_available BIGINT,
            is_renting BOOLEAN,
            is_returning BOOLEAN,
            capacity BIGINT,
            capacity_gap BIGINT,
            station_age_seconds BIGINT,
            station_late BOOLEAN,
            source_date DATE,
            source_version STRING,
            source_file STRING,
            silver_run_id STRING,
            silver_processed_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (source_date)
        TBLPROPERTIES ('format-version' = '2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS local.silver.weather_hourly (
            hour_utc TIMESTAMP,
            hour_new_york TIMESTAMP_NTZ,
            temperature_2m_c FLOAT,
            precipitation_mm FLOAT,
            wind_speed_10m_kmh FLOAT,
            source_date DATE,
            source_version STRING,
            source_file STRING,
            silver_run_id STRING,
            silver_processed_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (source_date)
        TBLPROPERTIES ('format-version' = '2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS local.silver.stations (
            station_id STRING,
            name STRING,
            short_name STRING,
            lat DOUBLE,
            lon DOUBLE,
            capacity BIGINT,
            attribute_hash STRING,
            valid_from DATE,
            valid_to DATE,
            is_current BOOLEAN,
            source_version STRING,
            source_file STRING,
            silver_run_id STRING,
            silver_processed_at TIMESTAMP
        )
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS local.silver.quarantine (
            source_name STRING,
            source_partition STRING,
            source_version STRING,
            record_key STRING,
            quarantine_reason STRING,
            raw_payload STRING,
            source_file STRING,
            bronze_run_id STRING,
            silver_run_id STRING,
            quarantined_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (source_name)
        TBLPROPERTIES ('format-version' = '2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS local.silver.reconciliation (
            silver_run_id STRING,
            source_name STRING,
            source_partition STRING,
            raw_rows BIGINT,
            accepted_rows BIGINT,
            quarantined_rows BIGINT,
            inserted_rows BIGINT,
            passed BOOLEAN,
            completed_at TIMESTAMP
        )
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')
        """
    )


def merge_quarantine(
    spark,
    rejected: DataFrame,
    *,
    source_name: str,
    source_partition: str,
    silver_run_id: str,
    processed_at: datetime,
) -> None:
    """MERGE reject theo source version + record key để rerun không nhân đôi"""

    payload_columns = [
        F.col(name) for name in sorted(rejected.columns) if not name.startswith("_silver")
    ]
    updates = rejected.select(
        F.lit(source_name).alias("source_name"),
        F.lit(source_partition).alias("source_partition"),
        F.col("_source_version").alias("source_version"),
        "_record_key",
        "quarantine_reason",
        F.to_json(F.struct(*payload_columns)).alias("raw_payload"),
        F.col("_source_file").alias("source_file"),
        F.col("_run_id").alias("bronze_run_id"),
        F.lit(silver_run_id).alias("silver_run_id"),
        F.lit(processed_at).cast("timestamp").alias("quarantined_at"),
    ).withColumnRenamed("_record_key", "record_key")

    view_name = f"{source_name}_quarantine_updates"
    updates.createOrReplaceTempView(view_name)
    spark.sql(
        f"""
        MERGE INTO {QUARANTINE} AS target
        USING {view_name} AS source
        ON  target.source_name = source.source_name
        AND target.source_version = source.source_version
        AND target.record_key = source.record_key
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def merge_stations(
    spark,
    silver_run_id: str,
    processed_at: datetime,
) -> dict:
    """Tạo station SCD2, chỉ thêm version khi thuộc tính thực sự thay đổi"""

    bronze = spark.table("local.bronze.station_information")
    staged = add_stable_record_key(bronze, "station")

    staged = (
        staged.withColumn("station_id_clean", clean_string("station_id"))
        .withColumn(
            "attribute_hash",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.coalesce(clean_string("name"), F.lit("")),
                    F.coalesce(clean_string("short_name"), F.lit("")),
                    F.coalesce(F.col("lat").cast("string"), F.lit("")),
                    F.coalesce(F.col("lon").cast("string"), F.lit("")),
                    F.coalesce(F.col("capacity").cast("string"), F.lit("")),
                ),
                256,
            ),
        )
        .withColumn(
            "quarantine_reason",
            reason_string(
                (F.col("station_id_clean").isNull(), "MISSING_STATION_ID"),
                (clean_string("name").isNull(), "MISSING_STATION_NAME"),
                (~F.col("lat").between(40.4, 41.1), "STATION_LAT_OUT_OF_RANGE"),
                (~F.col("lon").between(-74.3, -73.5), "STATION_LON_OUT_OF_RANGE"),
                (F.col("capacity") < 0, "NEGATIVE_CAPACITY"),
            ),
        )
    ).persist(StorageLevel.DISK_ONLY)

    raw_rows = staged.count()
    rejected = staged.where(F.col("quarantine_reason") != "")
    accepted = staged.where(F.col("quarantine_reason") == "")
    quarantined_rows = rejected.count()
    accepted_rows = accepted.count()

    if raw_rows != accepted_rows + quarantined_rows:
        raise ValueError("Station reconciliation failed")

    if quarantined_rows:
        merge_quarantine(
            spark,
            rejected,
            source_name="stations",
            source_partition="all",
            silver_run_id=silver_run_id,
            processed_at=processed_at,
        )

    rank_window = Window.partitionBy("station_id_clean", "_source_date").orderBy(
        F.col("_ingested_at").desc(), F.col("_source_version").desc()
    )
    observations = (
        accepted.withColumn("_rank", F.row_number().over(rank_window))
        .where(F.col("_rank") == 1)
        .select(
            F.col("station_id_clean").alias("station_id"),
            F.trim("name").alias("name"),
            F.trim("short_name").alias("short_name"),
            "lat",
            "lon",
            "capacity",
            "attribute_hash",
            F.col("_source_date").alias("valid_from"),
            F.col("_source_version").alias("source_version"),
            F.col("_source_file").alias("source_file"),
        )
    )
    observations.createOrReplaceTempView("station_observations")

    changes = spark.sql(
        f"""
        SELECT source.*
        FROM station_observations source
        LEFT JOIN {STATIONS} current
          ON current.station_id = source.station_id
         AND current.is_current = true
        WHERE current.station_id IS NULL
           OR (
                source.valid_from >= current.valid_from
            AND source.attribute_hash <> current.attribute_hash
           )
        """
    )

    # Source của MERGE vừa đọc chính target stations. Spark 4.1 có thể tạo
    # self-referencing plan và lỗi "No plan for TableReference". Local
    # checkpoint materialize 2.519 station rows và cắt lineage đó.
    changes = changes.localCheckpoint(eager=True)
    changed_rows = changes.count()

    before_rows = spark.table(STATIONS).count()
    if changed_rows:
        changes.createOrReplaceTempView("station_changes")
        spark.sql(
            f"""
            MERGE INTO {STATIONS} target
            USING station_changes source
            ON target.station_id = source.station_id
           AND target.is_current = true
            WHEN MATCHED
             AND source.valid_from > target.valid_from
            THEN UPDATE SET
                target.valid_to = date_sub(source.valid_from, 1),
                target.is_current = false
            """
        )
        spark.sql(
            f"""
            MERGE INTO {STATIONS} target
            USING station_changes source
            ON  target.station_id = source.station_id
            AND target.valid_from = source.valid_from
            WHEN MATCHED THEN UPDATE SET
                target.name = source.name,
                target.short_name = source.short_name,
                target.lat = source.lat,
                target.lon = source.lon,
                target.capacity = source.capacity,
                target.attribute_hash = source.attribute_hash,
                target.source_version = source.source_version,
                target.source_file = source.source_file,
                target.silver_run_id = '{silver_run_id}',
                target.silver_processed_at = TIMESTAMP '{processed_at.isoformat()}'
            WHEN NOT MATCHED THEN INSERT (
                station_id, name, short_name, lat, lon, capacity,
                attribute_hash, valid_from, valid_to, is_current,
                source_version, source_file, silver_run_id, silver_processed_at
            ) VALUES (
                source.station_id, source.name, source.short_name,
                source.lat, source.lon, source.capacity,
                source.attribute_hash, source.valid_from, NULL, true,
                source.source_version, source.source_file,
                '{silver_run_id}', TIMESTAMP '{processed_at.isoformat()}'
            )
            """
        )

    inserted_rows = spark.table(STATIONS).count() - before_rows
    duplicate_current = (
        spark.table(STATIONS)
        .where("is_current")
        .groupBy("station_id")
        .count()
        .where("count > 1")
        .count()
    )
    if duplicate_current:
        raise ValueError(f"SCD2 có {duplicate_current} station duplicate current")

    changes.unpersist()
    staged.unpersist()
    return {
        "source": "stations",
        "source_partition": "all",
        "raw_rows": raw_rows,
        "accepted_rows": accepted_rows,
        "quarantined_rows": quarantined_rows,
        "inserted_rows": inserted_rows,
    }


def merge_trips(
    spark,
    month: str,
    silver_run_id: str,
    processed_at: datetime,
) -> dict:
    """Chuẩn hóa trip, tách reject và MERGE accepted theo source version"""

    bronze = spark.table("local.bronze.trips").where(F.col("_source_month") == month)
    staged = prepare_trips(bronze, silver_run_id, processed_at).persist(StorageLevel.DISK_ONLY)

    raw_rows = staged.count()
    rejected = staged.where(F.col("quarantine_reason") != "")
    accepted = staged.where(F.col("quarantine_reason") == "")
    quarantined_rows = rejected.count()
    accepted_rows = accepted.count()
    if raw_rows != accepted_rows + quarantined_rows:
        raise ValueError("Trip reconciliation failed")

    if quarantined_rows:
        merge_quarantine(
            spark,
            rejected,
            source_name="trips",
            source_partition=month,
            silver_run_id=silver_run_id,
            processed_at=processed_at,
        )

    # Metadata 2026-12 không được map ngược vào trip 2026-02. Join có điều kiện
    # effective date nên trường mapping sẽ trung thực là UNMAPPED_TEMPORAL.
    stations = spark.table(STATIONS)
    start_station = stations.select(
        F.col("station_id").alias("_start_station_id"),
        F.col("valid_from").alias("_start_valid_from"),
        F.col("valid_to").alias("_start_valid_to"),
    )
    end_station = stations.select(
        F.col("station_id").alias("_end_station_id"),
        F.col("valid_from").alias("_end_valid_from"),
        F.col("valid_to").alias("_end_valid_to"),
    )
    trip_date = F.to_date("started_at_local")
    accepted = accepted.join(
        start_station,
        (F.col("start_station_id_clean") == F.col("_start_station_id"))
        & (trip_date >= F.col("_start_valid_from"))
        & (F.col("_start_valid_to").isNull() | (trip_date <= F.col("_start_valid_to"))),
        "left",
    ).join(
        end_station,
        (F.col("end_station_id_clean") == F.col("_end_station_id"))
        & (trip_date >= F.col("_end_valid_from"))
        & (F.col("_end_valid_to").isNull() | (trip_date <= F.col("_end_valid_to"))),
        "left",
    )

    updates = accepted.select(
        F.col("ride_id_clean").alias("ride_id"),
        F.col("_source_version").alias("source_version"),
        "rideable_type",
        F.col("member_casual").alias("member_type"),
        F.col("start_station_id_clean").alias("start_station_id"),
        "start_station_name",
        F.col("end_station_id_clean").alias("end_station_id"),
        "end_station_name",
        F.col("start_lat_clean").alias("start_lat"),
        F.col("start_lng_clean").alias("start_lng"),
        F.col("end_lat_clean").alias("end_lat"),
        F.col("end_lng_clean").alias("end_lng"),
        "started_at_local",
        "ended_at_local",
        "started_at_utc",
        "ended_at_utc",
        "started_hour_local",
        "started_hour_utc",
        "duration_seconds",
        "service_month",
        F.when(F.col("_start_station_id").isNotNull(), "MAPPED")
        .otherwise("UNMAPPED_TEMPORAL")
        .alias("start_station_mapping_status"),
        F.when(F.col("_end_station_id").isNotNull(), "MAPPED")
        .otherwise("UNMAPPED_TEMPORAL")
        .alias("end_station_mapping_status"),
        F.col("_source_file").alias("source_file"),
        F.col("_run_id").alias("bronze_run_id"),
        F.col("_ingested_at").alias("bronze_ingested_at"),
        F.lit(silver_run_id).alias("silver_run_id"),
        F.lit(processed_at).cast("timestamp").alias("silver_processed_at"),
        F.lit(True).alias("is_current"),
    )
    updates.createOrReplaceTempView("trip_updates")

    before_rows = spark.table(TRIPS).count()
    spark.sql(
        f"""
        MERGE INTO {TRIPS} target
        USING trip_updates source
        ON  target.ride_id = source.ride_id
        AND target.source_version = source.source_version
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    inserted_rows = spark.table(TRIPS).count() - before_rows

    if inserted_rows:
        spark.sql(
            f"""
            CREATE OR REPLACE TEMP VIEW trip_current_rank AS
            SELECT
                target.ride_id,
                target.source_version,
                ROW_NUMBER() OVER (
                    PARTITION BY target.ride_id
                    ORDER BY target.bronze_ingested_at DESC,
                             target.source_version DESC
                ) AS version_rank
            FROM {TRIPS} target
            INNER JOIN (
                SELECT DISTINCT ride_id FROM trip_updates
            ) affected ON target.ride_id = affected.ride_id
            """
        )
        spark.sql(
            f"""
            MERGE INTO {TRIPS} target
            USING trip_current_rank source
            ON  target.ride_id = source.ride_id
            AND target.source_version = source.source_version
            WHEN MATCHED
             AND target.is_current <> (source.version_rank = 1)
            THEN UPDATE SET target.is_current = source.version_rank = 1
            """
        )

    staged.unpersist()
    return {
        "source": "trips",
        "source_partition": month,
        "raw_rows": raw_rows,
        "accepted_rows": accepted_rows,
        "quarantined_rows": quarantined_rows,
        "inserted_rows": inserted_rows,
    }


def merge_status(spark, silver_run_id: str, processed_at: datetime) -> dict:
    """MERGE toàn bộ Bronze status theo dedupe key"""

    staged = prepare_status(
        spark.table("local.bronze.station_status"), silver_run_id, processed_at
    ).persist(StorageLevel.DISK_ONLY)
    raw_rows = staged.count()
    rejected = staged.where(F.col("quarantine_reason") != "")
    accepted = staged.where(F.col("quarantine_reason") == "")
    quarantined_rows = rejected.count()
    accepted_rows = accepted.count()
    if raw_rows != accepted_rows + quarantined_rows:
        raise ValueError("Status reconciliation failed")

    if quarantined_rows:
        merge_quarantine(
            spark,
            rejected,
            source_name="station_status",
            source_partition="all",
            silver_run_id=silver_run_id,
            processed_at=processed_at,
        )
    updates = accepted.select(
        "dedupe_key",
        F.col("station_id_clean").alias("station_id"),
        "fetched_at_utc",
        "last_reported_utc",
        "num_bikes_available",
        "num_docks_available",
        "is_renting",
        "is_returning",
        "capacity",
        "capacity_gap",
        "station_age_seconds",
        "station_late",
        F.col("_source_date").alias("source_date"),
        F.col("_source_version").alias("source_version"),
        F.col("_source_file").alias("source_file"),
        F.lit(silver_run_id).alias("silver_run_id"),
        F.lit(processed_at).cast("timestamp").alias("silver_processed_at"),
    )
    updates.createOrReplaceTempView("status_updates")
    before_rows = spark.table(STATUS).count()
    spark.sql(
        f"""
        MERGE INTO {STATUS} target
        USING status_updates source
        ON target.dedupe_key = source.dedupe_key
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    inserted_rows = spark.table(STATUS).count() - before_rows
    staged.unpersist()
    return {
        "source": "station_status",
        "source_partition": "all",
        "raw_rows": raw_rows,
        "accepted_rows": accepted_rows,
        "quarantined_rows": quarantined_rows,
        "inserted_rows": inserted_rows,
    }


def merge_weather(
    spark,
    month: str,
    silver_run_id: str,
    processed_at: datetime,
) -> dict:
    """MERGE weather của đúng tháng trip, không fill các ngày chưa thu thập"""

    bronze = spark.table("local.bronze.weather_hourly").where(
        F.date_format("hour_utc", "yyyy-MM") == month
    )
    staged = prepare_weather(bronze, silver_run_id, processed_at).persist(StorageLevel.DISK_ONLY)
    raw_rows = staged.count()
    rejected = staged.where(F.col("quarantine_reason") != "")
    accepted = staged.where(F.col("quarantine_reason") == "")
    quarantined_rows = rejected.count()
    accepted_rows = accepted.count()
    if raw_rows != accepted_rows + quarantined_rows:
        raise ValueError("Weather reconciliation failed")

    if quarantined_rows:
        merge_quarantine(
            spark,
            rejected,
            source_name="weather",
            source_partition=month,
            silver_run_id=silver_run_id,
            processed_at=processed_at,
        )
    updates = accepted.select(
        "hour_utc",
        "hour_new_york",
        "temperature_2m_c",
        "precipitation_mm",
        "wind_speed_10m_kmh",
        F.col("_source_date").alias("source_date"),
        F.col("_source_version").alias("source_version"),
        F.col("_source_file").alias("source_file"),
        F.lit(silver_run_id).alias("silver_run_id"),
        F.lit(processed_at).cast("timestamp").alias("silver_processed_at"),
    )
    updates.createOrReplaceTempView("weather_updates")
    before_rows = spark.table(WEATHER).count()
    spark.sql(
        f"""
        MERGE INTO {WEATHER} target
        USING weather_updates source
        ON  target.hour_utc = source.hour_utc
        AND target.source_version = source.source_version
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    inserted_rows = spark.table(WEATHER).count() - before_rows
    staged.unpersist()
    return {
        "source": "weather",
        "source_partition": month,
        "raw_rows": raw_rows,
        "accepted_rows": accepted_rows,
        "quarantined_rows": quarantined_rows,
        "inserted_rows": inserted_rows,
    }


def write_reconciliation(spark, run_id: str, results: list[dict]) -> None:
    """Append audit run sau khi mọi source đều thỏa raw = accepted + reject"""

    completed_at = datetime.now(UTC)
    rows = []
    for result in results:
        passed = result["raw_rows"] == (result["accepted_rows"] + result["quarantined_rows"])
        if not passed:
            raise ValueError(f"Reconciliation failed: {result['source']}")
        rows.append(
            {
                "silver_run_id": run_id,
                "source_name": result["source"],
                "source_partition": result["source_partition"],
                "raw_rows": result["raw_rows"],
                "accepted_rows": result["accepted_rows"],
                "quarantined_rows": result["quarantined_rows"],
                "inserted_rows": result["inserted_rows"],
                "passed": passed,
                "completed_at": completed_at,
            }
        )
    spark.createDataFrame(rows).writeTo(RECONCILIATION).append()


def write_audit(run_id: str, month: str, results: list[dict]) -> Path:
    AUDIT_ROOT.mkdir(parents=True, exist_ok=True)
    path = AUDIT_ROOT / f"silver-{month}-{run_id}.json"
    path.write_text(
        json.dumps(
            {
                "silver_run_id": run_id,
                "month": month,
                "completed_at_utc": datetime.now(UTC).isoformat(),
                "results": results,
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n"
    )
    return path


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True, help="YYYY-MM")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    try:
        datetime.strptime(args.month, "%Y-%m")
    except ValueError as error:
        parser.error(f"Month không hợp lệ: {error}")

    if args.dry_run:
        print(
            json.dumps(
                {
                    "mode": "DRY_RUN",
                    "month": args.month,
                    "inputs": [
                        "local.bronze.trips",
                        "local.bronze.station_status",
                        "local.bronze.weather_hourly",
                        "local.bronze.station_information",
                    ],
                    "outputs": [
                        TRIPS,
                        STATUS,
                        WEATHER,
                        STATIONS,
                        QUARANTINE,
                        RECONCILIATION,
                    ],
                },
                indent=2,
            )
        )
        return

    run_id = uuid.uuid4().hex
    processed_at = datetime.now(UTC)
    with bronze_write_lock():
        spark = build_spark(PROJECT_ROOT)
        try:
            create_tables(spark)
            results = [
                merge_stations(spark, run_id, processed_at),
                merge_trips(spark, args.month, run_id, processed_at),
                merge_status(spark, run_id, processed_at),
                merge_weather(spark, args.month, run_id, processed_at),
            ]
            write_reconciliation(spark, run_id, results)
            audit_path = write_audit(run_id, args.month, results)
            print(
                json.dumps(
                    {
                        "status": "COMPLETE",
                        "silver_run_id": run_id,
                        "audit": relative_path(audit_path),
                        "results": results,
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
