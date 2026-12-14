from datetime import UTC, datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from urban_mobility.lake.silver_quality import (
    prepare_status,
    prepare_trips,
    prepare_weather,
)
from urban_mobility.lake.spark import configure_java_for_spark, configure_python_for_spark


@pytest.fixture(scope="module")
def spark():
    configure_java_for_spark()
    configure_python_for_spark()
    session = (
        SparkSession.builder.master("local[1]")
        .appName("week6-quality-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "512m")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


TRIP_SCHEMA = T.StructType(
    [
        T.StructField("ride_id", T.StringType()),
        T.StructField("rideable_type", T.StringType()),
        T.StructField("started_at", T.StringType()),
        T.StructField("ended_at", T.StringType()),
        T.StructField("start_station_name", T.StringType()),
        T.StructField("start_station_id", T.StringType()),
        T.StructField("end_station_name", T.StringType()),
        T.StructField("end_station_id", T.StringType()),
        T.StructField("start_lat", T.StringType()),
        T.StructField("start_lng", T.StringType()),
        T.StructField("end_lat", T.StringType()),
        T.StructField("end_lng", T.StringType()),
        T.StructField("member_casual", T.StringType()),
        T.StructField("started_at_local", T.StringType()),
        T.StructField("ended_at_local", T.StringType()),
        T.StructField("_source_month", T.StringType()),
        T.StructField("_source_version", T.StringType()),
        T.StructField("_source_file", T.StringType()),
        T.StructField("_source_checksum", T.StringType()),
        T.StructField("_source_manifest", T.StringType()),
        T.StructField("_run_id", T.StringType()),
        T.StructField("_ingested_at", T.TimestampType()),
    ]
)


def trip_row(**overrides):
    row = {
        "ride_id": "R1",
        "rideable_type": "classic_bike",
        "started_at": "2026-02-01 08:00:00",
        "ended_at": "2026-02-01 08:10:00",
        "start_station_name": "Station A",
        "start_station_id": "S1",
        "end_station_name": "Station B",
        "end_station_id": "S2",
        "start_lat": "40.75",
        "start_lng": "-73.99",
        "end_lat": "40.76",
        "end_lng": "-73.98",
        "member_casual": "member",
        "started_at_local": "2026-02-01 08:00:00",
        "ended_at_local": "2026-02-01 08:10:00",
        "_source_month": "2026-02",
        "_source_version": "v1",
        "_source_file": "part.parquet",
        "_source_checksum": "checksum",
        "_source_manifest": "manifest.json",
        "_run_id": "bronze-run",
        "_ingested_at": datetime(2026, 2, 2, tzinfo=UTC),
    }
    row.update(overrides)
    return row


def trip_frame(spark, **overrides):
    """Cast trong Spark để timestamp NTZ không phụ thuộc timezone của macOS"""

    return (
        spark.createDataFrame([trip_row(**overrides)], TRIP_SCHEMA)
        .withColumn("started_at_local", F.col("started_at_local").cast("timestamp_ntz"))
        .withColumn("ended_at_local", F.col("ended_at_local").cast("timestamp_ntz"))
    )


def test_valid_trip_has_utc_time_and_duration(spark) -> None:
    frame = trip_frame(spark)
    prepared = prepare_trips(frame, "silver-run", datetime.now(UTC))
    result = prepared.first()
    utc_hour = prepared.select(F.date_format("started_at_utc", "HH")).first()[0]

    assert result.quarantine_reason == ""
    assert result.duration_seconds == 600
    # Kiểm tra trong Spark session UTC; Python collect hiển thị theo timezone host
    assert utc_hour == "13"


def test_trip_collects_multiple_quarantine_reasons(spark) -> None:
    frame = trip_frame(spark, start_station_id="", start_lat="")
    reason = prepare_trips(frame, "silver-run", datetime.now(UTC)).first()["quarantine_reason"]

    assert "MISSING_START_STATION" in reason
    assert "MISSING_COORDINATES" in reason


def test_negative_duration_is_quarantined(spark) -> None:
    frame = trip_frame(spark, ended_at_local="2026-02-01 07:50:00")
    reason = prepare_trips(frame, "silver-run", datetime.now(UTC)).first()["quarantine_reason"]

    assert "NON_POSITIVE_DURATION" in reason


def test_status_and_weather_ranges(spark) -> None:
    common = {
        "_source_version": "v1",
        "_source_file": "source",
        "_run_id": "run",
        "_ingested_at": datetime.now(UTC),
    }
    status = spark.createDataFrame(
        [
            {
                **common,
                "dedupe_key": "D1",
                "station_id": "S1",
                "fetched_at_utc": datetime.now(UTC),
                "last_reported_epoch": 1_700_000_000,
                "num_bikes_available": -1,
                "num_docks_available": 5,
            }
        ]
    )
    weather = spark.createDataFrame(
        [
            {
                **common,
                "hour_utc": datetime(2026, 2, 1, tzinfo=UTC),
                "temperature_2m_c": 10.0,
                "precipitation_mm": -1.0,
                "wind_speed_10m_kmh": 5.0,
            }
        ]
    )

    status_reason = prepare_status(status, "silver-run", datetime.now(UTC)).first()[
        "quarantine_reason"
    ]
    weather_reason = prepare_weather(weather, "silver-run", datetime.now(UTC)).first()[
        "quarantine_reason"
    ]

    assert status_reason == "NEGATIVE_BIKES"
    assert weather_reason == "NEGATIVE_PRECIPITATION"
