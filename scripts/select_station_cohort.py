"""Chọn 50 trạm có nhiều pickup trong mẫu và còn xuất hiện trên GBFS"""

import csv
import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

REPORT_DIR = Path("reports/week1")


def main() -> None:
    profile = json.loads((REPORT_DIR / "gbfs_profile.json").read_text(encoding="utf-8"))
    feed_url = profile["feeds"]["station_information"]["url"]

    request = urllib.request.Request(
        feed_url,
        headers={"User-Agent": "urban-mobility-portfolio/0.1"},
    )
    with urllib.request.urlopen(request, timeout=20) as response:
        stations = json.load(response)["data"]["stations"]

    # Trip CSV dùng mã ngắn như 6170.02, còn GBFS station_id là UUID
    # Vì vậy nối trip.start_station_id với GBFS station_information.short_name
    by_short_name = {}
    for station in stations:
        short_name = str(station.get("short_name") or "").strip()
        if not short_name:
            continue
        if short_name in by_short_name:
            raise RuntimeError(f"GBFS short_name bị trùng: {short_name}")
        by_short_name[short_name] = station

    with (REPORT_DIR / "station_pickups.csv").open(encoding="utf-8", newline="") as file:
        ranked = list(csv.DictReader(file))

    checked_at_utc = datetime.now(timezone.utc).isoformat()
    selected = []
    for trip_station in ranked:
        short_name = trip_station["station_id"]
        gbfs_station = by_short_name.get(short_name)
        if gbfs_station is None:
            continue
        selected.append(
            {
                "trip_station_id": short_name,
                "gbfs_station_id": gbfs_station["station_id"],
                "trip_station_name": trip_station["station_name"],
                "gbfs_station_name": gbfs_station["name"],
                "pickups_in_sample": trip_station["pickups"],
                "gbfs_checked_at_utc": checked_at_utc,
            }
        )
        if len(selected) == 50:
            break

    if len(selected) < 50:
        raise RuntimeError(f"Chỉ nối được {len(selected)} trạm, cần ít nhất 50")

    output = REPORT_DIR / "selected_stations_gbfs.csv"
    with output.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(selected[0]))
        writer.writeheader()
        writer.writerows(selected)

    print(f"Selected {len(selected)} matched stations")
    print(f"GBFS checked at UTC: {checked_at_utc}")
    print(f"Saved: {output}")


if __name__ == "__main__":
    main()
