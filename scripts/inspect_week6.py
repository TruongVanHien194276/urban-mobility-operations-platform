from pathlib import Path

from urban_mobility.lake.spark import build_spark


def show_query(spark, title: str, query: str) -> None:
    print(f"\n--- {title} ---")
    spark.sql(query).show(50, truncate=False)


def main() -> None:
    spark = build_spark(Path.cwd())
    try:
        show_query(
            spark,
            "Latest reconciliation",
            """
            WITH latest AS (
                SELECT silver_run_id
                FROM local.silver.reconciliation
                ORDER BY completed_at DESC
                LIMIT 1
            )
            SELECT source_name, source_partition, raw_rows, accepted_rows,
                   quarantined_rows, inserted_rows, passed
            FROM local.silver.reconciliation
            WHERE silver_run_id = (SELECT silver_run_id FROM latest)
            ORDER BY source_name
            """,
        )
        show_query(
            spark,
            "Trip quarantine reasons",
            """
            SELECT reason, COUNT(*) AS rows
            FROM (
                SELECT EXPLODE(SPLIT(quarantine_reason, '[|]')) AS reason
                FROM local.silver.quarantine
                WHERE source_name = 'trips'
            )
            GROUP BY reason
            ORDER BY rows DESC
            """,
        )
        show_query(
            spark,
            "Duplicate trip source key - must be empty",
            """
            SELECT ride_id, source_version, COUNT(*) AS rows
            FROM local.silver.trips
            GROUP BY ride_id, source_version
            HAVING COUNT(*) > 1
            """,
        )
        show_query(
            spark,
            "Duplicate current trip - must be empty",
            """
            SELECT ride_id, COUNT(*) AS rows
            FROM local.silver.trips
            WHERE is_current = true
            GROUP BY ride_id
            HAVING COUNT(*) > 1
            """,
        )
        show_query(
            spark,
            "Duplicate current station - must be empty",
            """
            SELECT station_id, COUNT(*) AS rows
            FROM local.silver.stations
            WHERE is_current = true
            GROUP BY station_id
            HAVING COUNT(*) > 1
            """,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
