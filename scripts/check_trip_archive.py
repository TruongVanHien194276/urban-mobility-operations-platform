"""Đọc danh mục và CSV headers của ZIP từ xa bằng HTTP Range"""

import argparse
import json
import struct
import urllib.request
import zlib
from datetime import datetime, timezone
from pathlib import Path

OUTPUT = Path("reports/week1/trip_archive_inventory.json")


def read_range(url: str, byte_range: str) -> bytes:
    request = urllib.request.Request(
        url,
        headers={
            "Range": f"bytes={byte_range}",
            "User-Agent": "urban-mobility-portfolio/0.1",
        },
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        # Nếu server bỏ qua Range, không đọc toàn bộ file 238 MB vào RAM
        if response.status != 206:
            raise RuntimeError("Server không hỗ trợ HTTP Range")
        return response.read()


def inspect_archive(month: str) -> dict:
    url = f"https://s3.amazonaws.com/tripdata/{month}-citibike-tripdata.zip"
    request = urllib.request.Request(
        url,
        method="HEAD",
        headers={"User-Agent": "urban-mobility-portfolio/0.1"},
    )
    with urllib.request.urlopen(request, timeout=20) as response:
        archive_size = int(response.headers["Content-Length"])

    tail = read_range(url, "-65536")
    end_offset = tail.rfind(b"PK\x05\x06")
    if end_offset < 0:
        raise RuntimeError("Không thấy ZIP end-of-central-directory")

    _, _, _, _, entry_count, directory_size, directory_offset, _ = struct.unpack_from(
        "<IHHHHIIH", tail, end_offset
    )
    directory = read_range(
        url, f"{directory_offset}-{directory_offset + directory_size - 1}"
    )

    members = []
    cursor = 0
    for _ in range(entry_count):
        values = struct.unpack_from("<IHHHHHHIIIHHHHHII", directory, cursor)
        signature = values[0]
        compression = values[4]
        compressed_size = values[8]
        name_size, extra_size, comment_size = values[10:13]
        local_offset = values[-1]
        if signature != 0x02014B50:
            raise RuntimeError("ZIP central directory không hợp lệ")

        name = directory[cursor + 46 : cursor + 46 + name_size].decode("utf-8")
        cursor += 46 + name_size + extra_size + comment_size
        if not name.lower().endswith(".csv"):
            continue

        local_header = read_range(url, f"{local_offset}-{local_offset + 4095}")
        local_values = struct.unpack_from("<IHHHHHIIIHH", local_header)
        if local_values[0] != 0x04034B50:
            raise RuntimeError(f"ZIP local header không hợp lệ: {name}")
        data_offset = local_offset + 30 + local_values[-2] + local_values[-1]
        data = read_range(url, f"{data_offset}-{data_offset + 8191}")
        if compression == 8:
            data = zlib.decompressobj(-15).decompress(data)
        elif compression != 0:
            raise RuntimeError(f"Compression chưa hỗ trợ: {compression}")

        header = data.splitlines()[0].decode("utf-8-sig")
        members.append(
            {
                "name": name,
                "compressed_size_bytes": compressed_size,
                "header": header.split(","),
            }
        )

    if not members:
        raise RuntimeError("ZIP không có CSV")
    if any(member["header"] != members[0]["header"] for member in members[1:]):
        raise RuntimeError("CSV trong cùng tháng có header khác nhau")

    return {
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "source_url": url,
        "archive_size_bytes": archive_size,
        "csv_count": len(members),
        "headers_match": True,
        "members": members,
        "scope": "Headers only via HTTP Range; full-month row counts not computed",
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", default="202602")
    args = parser.parse_args()
    if len(args.month) != 6 or not args.month.isdigit():
        parser.error("--month phải có dạng YYYYMM")

    result = inspect_archive(args.month)
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(f"Archive bytes: {result['archive_size_bytes']:,}")
    print(f"CSV members: {result['csv_count']}")
    print(f"Headers match: {result['headers_match']}")
    print(f"Saved: {OUTPUT}")


if __name__ == "__main__":
    main()
