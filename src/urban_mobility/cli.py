import argparse
import json
import re
import sys
import urllib.request
from urllib.error import HTTPError, URLError

from pydantic import ValidationError

from urban_mobility.config import Settings


class SourceProbeError(RuntimeError):
    def __init__(self, reason_code: str, detail: str) -> None:
        self.reason_code = reason_code
        super().__init__(f"{reason_code}: {detail}")


def build_plan(month: str, settings: Settings) -> dict:
    if not re.fullmatch(r"\d{6}", month):
        raise ValueError("MONTH_INVALID: dùng YYYYMM, ví dụ 202602")

    if not 1 <= int(month[4:]) <= 12:
        raise ValueError("MONTH_INVALID: tháng phải từ 01 đến 12")

    base_url = str(settings.citi_base_url).rstrip("/")
    url = f"{base_url}/{month}-citibike-tripdata.zip"

    return {
        "month": month,
        "source_url": url,
        "target_path": str(settings.raw_dir / f"{month}-citibike-tripdata.zip"),
        "max_download_bytes": settings.max_download_mb * 1024 * 1024,
        "note": "Week 2 chỉ lập kế hoạch hoặc HEAD probe, chưa tải file",
    }


def probe_archive(url: str, max_bytes: int, opener=urllib.request.urlopen) -> dict:
    # HEAD chỉ đọc metadata HTTP, không tải thân ZIP
    request = urllib.request.Request(
        url, method="HEAD", headers={"User-Agent": "urban-mobility-portfolio/0.1"}
    )

    try:
        with opener(request, timeout=20) as response:
            size_text = response.headers.get("Content-Length")
            content_type = response.headers.get("Content-Type", "")
    except (HTTPError, URLError) as error:
        raise SourceProbeError("SOURCE_UNAVAILABLE", str(error)) from error

    if not size_text or not size_text.isdigit():
        raise SourceProbeError("SOURCE_SIZE_UNKNOWN", "Nguồn không trả Content-Length")

    size = int(size_text)
    if size > max_bytes:
        raise SourceProbeError(
            "SOURCE_TOO_LARGE", f"{size:,} bytes vượt giới hạn {max_bytes:,} bytes"
        )

    return {
        "source_status": "AVAILABLE",
        "content_length_bytes": size,
        "content_type": content_type,
    }


def run(
    argv: list[str] | None = None,
    *,
    settings: Settings | None = None,
    opener=urllib.request.urlopen,
) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", default="202602")

    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--probe-head", action="store_true")
    args = parser.parse_args(argv)

    try:
        current_settings = settings or Settings.from_env()
        plan = build_plan(args.month, current_settings)
    except (ValidationError, ValueError) as error:
        print(f"CONFIG_OR_INPUT_INVALID: {error}", file=sys.stderr)
        return 2

    # In kế hoạch trước mọi hành động có thể gọi mạng
    plan["mode"] = "PROBE_HEAD" if args.probe_head else "DRY_RUN"
    print(json.dumps(plan, ensure_ascii=False))

    if not args.probe_head:
        return 0

    if not current_settings.allow_network:
        print("NETWORK_DISABLED: đặt MOBILITY_ALLOW_NETWORK=true", file=sys.stderr)
        return 2

    try:
        result = probe_archive(plan["source_url"], plan["max_download_bytes"], opener=opener)
    except SourceProbeError as error:
        print(str(error), file=sys.stderr)
        return 2

    print(json.dumps(result, ensure_ascii=False))
    return 0


def main() -> None:
    raise SystemExit(run())


if __name__ == "__main__":
    main()
