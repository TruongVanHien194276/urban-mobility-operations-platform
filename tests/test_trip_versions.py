import csv
import io
import json
import sys
import zipfile
from pathlib import Path

import pyarrow.parquet as pq

from urban_mobility.ingest import trips


def write_source(path: Path, ride_id: str) -> None:
    text = io.StringIO()
    writer = csv.DictWriter(text, fieldnames=trips.RAW_COLUMNS)
    writer.writeheader()
    writer.writerow(
        {
            "ride_id": ride_id,
            "rideable_type": "electric_bike",
            "started_at": "2026-02-01 10:00:00",
            "ended_at": "2026-02-01 10:10:00",
            "start_station_id": "1",
            "end_station_id": "2",
            "member_casual": "member",
        }
    )
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("202602-citibike-tripdata_1.csv", text.getvalue())


def test_rerun_skips_same_source_and_keeps_correction(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    source = tmp_path / "source.zip"
    month_dir = Path("data/tmp/week3/smoke/month=2026-02")

    def run() -> None:
        monkeypatch.setattr(
            sys,
            "argv",
            ["trips", "--month", "2026-02", "--sample-zip", str(source), "--execute"],
        )
        trips.main()

    write_source(source, "ride-A")
    run()
    first_version = json.loads((month_dir / "current.json").read_text())["version"]
    first_manifest_text = (month_dir / first_version / "manifest.json").read_text()
    first_manifest = json.loads(first_manifest_text)
    assert first_manifest["row_count"] == 1
    part = pq.ParquetFile(month_dir / first_version / "part-00000.parquet")
    assert part.metadata.num_rows == 1
    assert set(trips.RAW_COLUMNS).issubset(part.schema_arrow.names)

    run()
    assert len(list(month_dir.glob("version=*"))) == 1

    write_source(source, "ride-B")
    run()
    second_version = json.loads((month_dir / "current.json").read_text())["version"]
    assert second_version != first_version
    assert len(list(month_dir.glob("version=*"))) == 2
    assert (month_dir / first_version / "manifest.json").read_text() == first_manifest_text
