import json
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


OUTPUT = Path("reports/week1/weather_profile.json")

params = {
    "latitude": 40.7128,
    "longitude": -74.0060,
    "start_date": "2026-02-01",
    "end_date": "2026-02-01",
    "hourly": "temperature_2m,precipitation,wind_speed_10m",
    "timezone": "UTC"
}

url = (
    "https://archive-api.open-meteo.com/v1/archive?"
    + urllib.parse.urlencode(params)
)

request = urllib.request.Request(
    url,
    headers={"User-Agent": "urban-mobility-portfolio/0.1"}
)

try:
    with urllib.request.urlopen(request, timeout=20) as response:
        payload = json.load(response)
except urllib.error.HTTPError as error:
    reason = error.read().decode("utf-8", errors="replace")
    raise RuntimeError(f"Open-Meteo HTTP {error.code}: {reason}") from error

hourly = payload["hourly"]
hours = hourly["time"]

if len(hours) != 24:
    raise RuntimeError(f"Chờ 24 giờ UTC, thực tế nhận {len(hours)}")

profile = {
    "source_url": url,
    "requested_date": params["start_date"],
    "requested_timezone": params["timezone"],
    "returned_timezone": payload["timezone"],
    "hour_count": len(hours),
    "first_hour": hours[0],
    "last_hour": hours[-1],
    "fields": sorted(hourly),
    "units": payload["hourly_units"],
    "note": "Weather thực tế dùng cho phân tích; train forecast cần weather forecast có sẵn tại prediction time",
}

OUTPUT.parent.mkdir(parents=True, exist_ok=True)
OUTPUT.write_text(
    json.dumps(profile, ensure_ascii=False, indent=2),
    encoding="utf-8"
)

print(f"Weather hours: {len(hours)}")
print(f"Fields: {', '.join(profile['fields'])}")
print(f"Saved: {OUTPUT}")
