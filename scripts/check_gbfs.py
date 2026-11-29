import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

DISCOVERY_URL = "https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json"
OUTPUT = Path("reports/week1/gbfs_profile.json")

REQUIRED_FIELDS = {
    "station_information": {"station_id", "name", "lat", "lon", "capacity"},
    "station_status": {
        "station_id",
        "num_bikes_available",
        "num_docks_available",
        "last_reported"
    }
}


def fetch_json(url: str) -> dict:
    # timeout tránh treo vô hạn nếu API chậm
    request = urllib.request.Request(
        url,
        headers={"User-Agent": "urban-mobility-portfolio/0.1"},
    )
    with urllib.request.urlopen(request, timeout=20) as response:
        return json.load(response)


def main() -> None:
    discovery = fetch_json(DISCOVERY_URL)

    # Discovery trả URL feed đang có hiệu lực
    # Không hardcode URL station_status vì nhà cung cấp có thể đổi host
    feed_list = discovery["data"]["en"]["feeds"]
    feed_urls = {
        feed["name"]: feed["url"]
        for feed in feed_list
    }

    result = {
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "discovery_url": DISCOVERY_URL,
        "discovery_version": discovery.get("version"),
        "feeds": {}
    }

    for feed_name, required in REQUIRED_FIELDS.items():
        if feed_name not in feed_urls:
            raise RuntimeError(f"Discovery thiếu feed {feed_name}")

        feed_url = feed_urls[feed_name]
        payload = fetch_json(feed_url)
        stations = payload["data"]["stations"]

        # Kiểm tra toàn bộ record, không chỉ dòng đầu tiên
        bad_rows = sum(
            any(field not in station for field in required)
            for station in stations
        )
        if bad_rows:
            raise RuntimeError(f"{feed_name} có {bad_rows} record thiếu trường bắt buộc")

        stations_ids = [str(row["station_id"]) for row in stations]

        result["feeds"][feed_name] = {
            "url": feed_url,
            "version": payload.get("version"),
            "ttl_seconds": payload.get("ttl"),
            "last_updated_epoch": payload.get("last_updated"),
            "station_count": len(stations),
            "duplicate_station_ids": len(stations_ids) - len(set(stations_ids)),
            "fields": sorted(
                {
                    key for row in stations
                    for key in row
                }
            )
        }

        print(
            f"{feed_name}: stations={len(stations)}, "
            f"ttl={payload.get('ttl')}s, "
            f"duplicated_ids={result['feeds'][feed_name]['duplicate_station_ids']}"
        )

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(
        json.dumps(result, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )
    print(f"Saved: {OUTPUT}")

if __name__ == "__main__":
    main()
