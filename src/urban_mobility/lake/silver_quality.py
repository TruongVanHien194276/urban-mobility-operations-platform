from datetime import datetime

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

NYC_MIN_LAT = 40.4
NYC_MAX_LAT = 41.1
NYC_MIN_LON = -74.3
NYC_MAX_LON = -73.5


def clean_string(column_name: str) -> Column:
    """Trim chuỗi và đổi chuỗi rỗng thành null"""

    value = F.trim(F.col(column_name))
    return F.when(F.length(value) > 0, value)


def safe_double(column_name: str) -> Column:
    """Parse số mà không làm Spark ANSI mode dừng job vì chuỗi rỗng"""

    return F.expr(f"try_cast(`{column_name}` as double)")


def reason_string(*rules: tuple[Column, str]) -> Column:
    """Ghép tất cả quality reason của một record bằng dấu |"""

    values = F.array(*[F.when(condition, F.lit(reason_code)) for condition, reason_code in rules])
    return F.concat_ws("|", F.array_compact(values))


def add_stable_record_key(frame: DataFrame, key_prefix: str) -> DataFrame:
    """Tạo key ổn định, kể cả khi raw có nhiều dòng giống hệt nhau"""

    fingerprint_columns = [F.col(name) for name in sorted(frame.columns)]
    frame = frame.withColumn(
        "_row_fingerprint",
        F.sha2(F.to_json(F.struct(*fingerprint_columns)), 256),
    )

    occurrence_window = Window.partitionBy("_source_version", "_row_fingerprint").orderBy(
        "_source_file", "_ingested_at"
    )

    return frame.withColumn(
        "_occurrence_number", F.row_number().over(occurrence_window)
    ).withColumn(
        "_record_key",
        F.concat_ws(
            ":",
            F.lit(key_prefix),
            "_row_fingerprint",
            F.col("_occurrence_number").cast("string"),
        ),
    )


def prepare_trips(
    bronze: DataFrame,
    silver_run_id: str,
    processed_at: datetime,
) -> DataFrame:
    """Chuẩn hóa trip và gắn quarantine reason nhưng chưa ghi Iceberg"""

    frame = add_stable_record_key(bronze, "trip")

    source_key_window = Window.partitionBy("ride_id", "_source_version").orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").desc()
    )

    frame = (
        frame.withColumn("_source_key_rank", F.row_number().over(source_key_window))
        .withColumn("ride_id_clean", clean_string("ride_id"))
        .withColumn("start_station_id_clean", clean_string("start_station_id"))
        .withColumn("end_station_id_clean", clean_string("end_station_id"))
        .withColumn("start_lat_clean", safe_double("start_lat"))
        .withColumn("start_lng_clean", safe_double("start_lng"))
        .withColumn("end_lat_clean", safe_double("end_lat"))
        .withColumn("end_lng_clean", safe_double("end_lng"))
    )

    # Citi Bike timestamps là giờ New York không kèm offset. Tên timezone xử lý
    # đúng EST/EDT và các ngày chuyển daylight saving time.
    frame = (
        frame.withColumn(
            "started_at_utc",
            F.to_utc_timestamp("started_at_local", "America/New_York"),
        )
        .withColumn(
            "ended_at_utc",
            F.to_utc_timestamp("ended_at_local", "America/New_York"),
        )
        .withColumn(
            "started_hour_local",
            F.date_trunc("hour", "started_at_local").cast("timestamp_ntz"),
        )
        .withColumn("started_hour_utc", F.date_trunc("hour", "started_at_utc"))
        .withColumn(
            "duration_seconds",
            F.col("ended_at_utc").cast("long") - F.col("started_at_utc").cast("long"),
        )
    )

    missing_coordinates = (
        F.col("start_lat_clean").isNull()
        | F.col("start_lng_clean").isNull()
        | F.col("end_lat_clean").isNull()
        | F.col("end_lng_clean").isNull()
    )
    outside_nyc = (
        ~F.col("start_lat_clean").between(NYC_MIN_LAT, NYC_MAX_LAT)
        | ~F.col("end_lat_clean").between(NYC_MIN_LAT, NYC_MAX_LAT)
        | ~F.col("start_lng_clean").between(NYC_MIN_LON, NYC_MAX_LON)
        | ~F.col("end_lng_clean").between(NYC_MIN_LON, NYC_MAX_LON)
    )

    return (
        frame.withColumn(
            "quarantine_reason",
            reason_string(
                (F.col("ride_id_clean").isNull(), "MISSING_RIDE_ID"),
                (F.col("_source_key_rank") > 1, "DUPLICATE_SOURCE_KEY"),
                (F.col("start_station_id_clean").isNull(), "MISSING_START_STATION"),
                (F.col("end_station_id_clean").isNull(), "MISSING_END_STATION"),
                (
                    F.col("started_at_local").isNull() | F.col("ended_at_local").isNull(),
                    "INVALID_TIMESTAMP",
                ),
                (F.col("duration_seconds") <= 0, "NON_POSITIVE_DURATION"),
                (F.col("duration_seconds") > 86_400, "DURATION_OVER_24H"),
                (missing_coordinates, "MISSING_COORDINATES"),
                (outside_nyc, "OUTSIDE_NYC_BBOX"),
                (
                    ~F.col("member_casual").isin("member", "casual"),
                    "INVALID_MEMBER_TYPE",
                ),
            ),
        )
        .withColumn("service_month", F.date_format("started_at_local", "yyyy-MM"))
        .withColumn("_silver_run_id", F.lit(silver_run_id))
        .withColumn("_silver_processed_at", F.lit(processed_at).cast("timestamp"))
    )


def prepare_status(
    bronze: DataFrame,
    silver_run_id: str,
    processed_at: datetime,
) -> DataFrame:
    """Chuẩn hóa station status và phát hiện duplicate/giá trị âm"""

    frame = add_stable_record_key(bronze, "status")
    key_window = Window.partitionBy("dedupe_key").orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").desc()
    )

    return (
        frame.withColumn("_source_key_rank", F.row_number().over(key_window))
        .withColumn("station_id_clean", clean_string("station_id"))
        .withColumn(
            "last_reported_utc",
            F.to_timestamp(F.from_unixtime("last_reported_epoch")),
        )
        .withColumn(
            "quarantine_reason",
            reason_string(
                (F.col("station_id_clean").isNull(), "MISSING_STATION_ID"),
                (F.col("dedupe_key").isNull(), "MISSING_DEDUPE_KEY"),
                (F.col("_source_key_rank") > 1, "DUPLICATE_STATUS_KEY"),
                (F.col("fetched_at_utc").isNull(), "MISSING_FETCHED_AT"),
                (F.col("num_bikes_available") < 0, "NEGATIVE_BIKES"),
                (F.col("num_docks_available") < 0, "NEGATIVE_DOCKS"),
            ),
        )
        .withColumn("_silver_run_id", F.lit(silver_run_id))
        .withColumn("_silver_processed_at", F.lit(processed_at).cast("timestamp"))
    )


def prepare_weather(
    bronze: DataFrame,
    silver_run_id: str,
    processed_at: datetime,
) -> DataFrame:
    """Chuẩn hóa weather hour UTC/local và kiểm tra range vật lý"""

    frame = add_stable_record_key(bronze, "weather")
    key_window = Window.partitionBy("hour_utc", "_source_version").orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").desc()
    )

    return (
        frame.withColumn("_source_key_rank", F.row_number().over(key_window))
        .withColumn(
            "hour_new_york",
            F.from_utc_timestamp("hour_utc", "America/New_York").cast("timestamp_ntz"),
        )
        .withColumn(
            "quarantine_reason",
            reason_string(
                (F.col("hour_utc").isNull(), "MISSING_HOUR"),
                (F.col("_source_key_rank") > 1, "DUPLICATE_WEATHER_KEY"),
                (
                    ~F.col("temperature_2m_c").between(-60.0, 60.0),
                    "TEMPERATURE_OUT_OF_RANGE",
                ),
                (F.col("precipitation_mm") < 0, "NEGATIVE_PRECIPITATION"),
                (F.col("wind_speed_10m_kmh") < 0, "NEGATIVE_WIND_SPEED"),
            ),
        )
        .withColumn("_silver_run_id", F.lit(silver_run_id))
        .withColumn("_silver_processed_at", F.lit(processed_at).cast("timestamp"))
    )
